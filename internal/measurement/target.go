package measurement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"time"
)

// MaxDuration is the ceiling of any configurable time limit (Limits.MaxDuration, MaxLatency)
// and of a client's warm-up + duration: a sanity bound, not a measurement limit.
const MaxDuration = time.Hour

// MaxPings is the ceiling of Limits.MaxPings: a sanity bound that keeps pings x ping_interval
// (at most MaxDuration) from overflowing time.Duration.
const MaxPings = 1_000_000

// DefaultMaxDuration is the Target's default limit for one transfer, warm-up included
// (-max-duration). Longer requests are refused with 400.
const DefaultMaxDuration = 30 * time.Second

// downloadSlice is the most a download writes between two deadline checks.
const downloadSlice = 64 << 10

// abandonWait bounds how long a request waits for the abandoned request before it (reset, so it
// normally ends at once).
const abandonWait = time.Second

// uploadGrace is extra time a Target tolerates over its max duration before cutting an upload that
// came without a session (Serve* handlers used directly). With a session the plan's grace is used.
const uploadGrace = 2 * time.Second

// Target is the server side counterpart of Download / Upload / Latency.
//
//	t := NewTarget(payload, DefaultLimits())
//	srv := &http.Server{Handler: t.Handler(), ConnContext: t.ConnContext, ...}
//
// Handler serves the session endpoints and gates /ping, /download and /upload by the session
// token: one run at a time holds the Target for all its subtests (see session.go).
// The Serve* handlers alone apply no session (tests, custom muxes).
type Target struct {
	payload  []byte
	lim      Limits
	sessions *sessionLease
}

// NewTarget panics on invalid limits (a programming error: cmd/target validates its flags).
func NewTarget(payload []byte, lim Limits) *Target {
	if err := lim.Validate(); err != nil {
		panic("measurement: " + err.Error())
	}
	if len(payload) == 0 {
		panic("measurement: empty payload")
	}
	return &Target{payload: payload, lim: lim, sessions: newSessionLease(lim)}
}

// Handler returns the Client <-> Target contract with sessions.
func (t *Target) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /session", t.handleOpenSession)
	mux.HandleFunc("DELETE /session", t.closeSession)
	mux.Handle("GET /ping", t.inSession(KindLatency, t.ServePing))
	mux.Handle("GET /download", t.inSession(KindDownload, t.ServeDownload))
	mux.Handle("POST /upload", t.inSession(KindUpload, t.ServeUpload))
	return mux
}

type connCtxKey struct{}

// ConnContext is for http.Server.ConnContext: it lets a session reset its own connections.
func (t *Target) ConnContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connCtxKey{}, c)
}

func requestConn(r *http.Request) net.Conn {
	c, _ := r.Context().Value(connCtxKey{}).(net.Conn)
	return c
}

// peerName is the CN of the verified client certificate ("" over plain HTTP).
func peerName(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}
	return r.TLS.PeerCertificates[0].Subject.CommonName
}

// handleOpenSession: POST /session -> 201 SessionGrant; 400 plan outside the limits;
// 429 + Retry-After (seconds) while another session holds or drains the Target.
func (t *Target) handleOpenSession(w http.ResponseWriter, r *http.Request) {
	p, err := t.requestPlan(w, r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s, retry := t.sessions.open(peerName(r), p)
	if s == nil {
		w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(retry.Seconds())))))
		http.Error(w, "target busy", http.StatusTooManyRequests)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	if err := json.NewEncoder(w).Encode(SessionGrant{
		Token: s.token, Grace: p.grace.String(), MaxLatency: t.lim.MaxLatency.String(),
		IdleTimeout: t.lim.IdleTimeout.String(), MaxUntil: s.maxUntil,
	}); err != nil {
		slog.Warn("write response", "err", err)
	}
}

// requestPlan reads the body of POST /session (one JSON object, known fields, at most 4 KiB)
// and checks the plan against the limits.
func (t *Target) requestPlan(w http.ResponseWriter, r *http.Request) (plan, error) {
	var req SessionRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return plan{}, fmt.Errorf("invalid json: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return plan{}, errors.New("invalid json: unexpected data after JSON value")
	}
	return t.lim.parsePlan(req)
}

// AbortedParam on DELETE /session (=1) says a subtest failed on the client: the Target drains
// before the next session, as after a request that failed on its side.
const AbortedParam = "aborted"

// closeSession: DELETE /session -> 204 (also when it already ended); 423 not the holder.
func (t *Target) closeSession(w http.ResponseWriter, r *http.Request) {
	aborted := r.URL.Query().Get(AbortedParam) == "1"
	code, msg := t.sessions.close(r.Header.Get(SessionHeader), peerName(r), requestConn(r), aborted)
	if code != http.StatusNoContent {
		http.Error(w, msg, code)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// outcome is how a gated handler ended; a failed one marks the session dirty.
type outcome struct {
	plan   plan
	failed bool
}

type outcomeCtxKey struct{}

// outcomeOf is nil when the handler runs without a session.
func outcomeOf(r *http.Request) *outcome {
	o, _ := r.Context().Value(outcomeCtxKey{}).(*outcome)
	return o
}

// fail marks the request as ended abnormally (no-op without a session).
func (o *outcome) fail() {
	if o != nil {
		o.failed = true
	}
}

// inSession admits the request into the current session or refuses it:
// 423 no session / not the holder, 410 session ended, 409 outside the plan, 429 pings too fast.
func (t *Target) inSession(k Kind, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, owner, conn := r.Header.Get(SessionHeader), peerName(r), requestConn(r)
		s, code, msg := t.sessions.enter(token, owner, k, conn)
		if s == nil && code == http.StatusConflict {
			// the client gave up its previous request: end it, then admit this one
			if done := t.sessions.abandonActive(token, owner, conn); done != nil {
				select {
				case <-done:
					s, code, msg = t.sessions.enter(token, owner, k, conn)
				case <-time.After(abandonWait):
				case <-r.Context().Done():
				}
			} else {
				// the old request ended between the two calls (or the session expired, or the
				// 409 was not about an active request): decide again instead of a stale 409
				s, code, msg = t.sessions.enter(token, owner, k, conn)
			}
		}
		if s == nil {
			http.Error(w, msg, code)
			return
		}
		o := &outcome{plan: s.plan}
		completed := false // a panic counts as an abnormal end
		defer func() { t.sessions.exit(s, o.failed || !completed) }()
		h(w, r.WithContext(context.WithValue(r.Context(), outcomeCtxKey{}, o)))
		completed = true
	})
}

// parseDuration reads a query parameter; allowZero controls whether 0 (or missing) is valid.
func parseDuration(r *http.Request, name string, allowZero bool, maxD time.Duration) (time.Duration, error) {
	s := r.URL.Query().Get(name)
	if s == "" && allowZero {
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	if d < 0 || (d == 0 && !allowZero) || d > maxD {
		return 0, errors.New("out of range")
	}
	return d, nil
}

// ServeDownload streams repeated payload for ?duration= (time.ParseDuration format).
// The client asks for warm-up + measured duration and measures on its side.
// Bytes written by the Target are sent as HTTP trailer X-Sent-Bytes.
// Missing/invalid/<=0/>max duration -> 400; longer than the session plan -> 409.
func (t *Target) ServeDownload(w http.ResponseWriter, r *http.Request) {
	d, err := parseDuration(r, "duration", false, t.lim.MaxDuration)
	if err != nil {
		http.Error(w, "invalid duration", http.StatusBadRequest)
		return
	}
	o := outcomeOf(r)
	if o != nil && d > o.plan.warmup+o.plan.duration {
		http.Error(w, "duration exceeds the session plan", http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	// Sender count goes in a trailer: it is known only after the last write.
	w.Header().Set("Trailer", SentBytesHeader)
	var sent int64
	deadline := time.Now().Add(d)
	// small slices of the payload: one blocking Write on a slow link must not run far past
	// the deadline (a whole 64 MiB payload could take longer than the client's grace)
	for off := 0; time.Now().Before(deadline); {
		n, err := w.Write(t.payload[off:min(off+downloadSlice, len(t.payload))])
		sent += int64(n)
		if err != nil {
			o.fail()
			return // client gone (or session revoked), no trailer
		}
		off = (off + n) % len(t.payload)
	}
	w.Header().Set(SentBytesHeader, strconv.FormatInt(sent, 10))
}

// ServeUpload measures received bytes (receiver side) and responds JSON
// {bytes, elapsed_ns, warmup_bytes, warmup_ns}.
// Clock starts at the first body byte (TLS handshake and headers excluded),
// bytes before start+warmup are discarded. ?warmup= is optional (default 0).
// The body is cut (400) at first byte + warmup + duration + grace of the session plan
// (without a session: the Target's max duration + uploadGrace).
func (t *Target) ServeUpload(w http.ResponseWriter, r *http.Request) {
	warmup, err := parseDuration(r, "warmup", true, t.lim.MaxDuration)
	if err != nil {
		http.Error(w, "invalid warmup", http.StatusBadRequest)
		return
	}
	o := outcomeOf(r)
	limit := t.lim.MaxDuration + uploadGrace
	if o != nil {
		limit = o.plan.warmup + o.plan.duration + o.plan.grace
	}

	cutoff := uploadDeadline(w, limit)

	m := newMeter(warmup)
	buf := make([]byte, 64*1024)
	for {
		n, err := r.Body.Read(buf)
		if n > 0 {
			now := time.Now()
			if !m.started() {
				m.beginWithFirst(n, now)
			} else {
				m.add(n, now)
			}
			if now.Sub(m.start) > limit {
				o.fail() // the client is still sending
				http.Error(w, "upload too long", http.StatusBadRequest)
				return
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			o.fail()
			rejectLate(w, cutoff)
			return // client gone, broken body or session revoked
		}
	}

	res := m.result() // zero if body ended before warm-up
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(uploadResult{
		Bytes: res.Bytes, ElapsedNs: int64(res.Elapsed),
		WarmupBytes: res.WarmupBytes, WarmupNs: int64(res.WarmupElapsed),
	}); err != nil {
		slog.Warn("write response", "err", err)
	}
}

// uploadDeadline sets a read deadline on the upload body: the length check in ServeUpload runs
// per received block, so a client that stalls mid-body would otherwise block Read, and hold
// the Target, until the server's ReadTimeout.
func uploadDeadline(w http.ResponseWriter, limit time.Duration) time.Time {
	cutoff := time.Now().Add(limit)
	if err := http.NewResponseController(w).SetReadDeadline(cutoff); err != nil {
		slog.Warn("upload read deadline", "err", err)
	}
	return cutoff
}

// rejectLate answers 400 when a read failed because the upload ran past its cutoff.
func rejectLate(w http.ResponseWriter, cutoff time.Time) {
	if time.Now().After(cutoff) {
		http.Error(w, "upload too long", http.StatusBadRequest)
	}
}

// ServePing responds 200 with empty body.
func (t *Target) ServePing(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}
