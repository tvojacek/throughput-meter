package measurement

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// MaxDuration is the ceiling of any configurable time limit (Limits.MaxDuration)
// and of a client's warm-up + duration: a sanity bound, not a measurement limit.
const MaxDuration = time.Hour

// DefaultMaxDuration is the Target's default limit for one transfer, warm-up included
// (-max-duration). Longer requests are refused with 400.
const DefaultMaxDuration = 30 * time.Second

// downloadSlice is the most a download writes between two deadline checks.
const downloadSlice = 64 << 10

// uploadGrace is extra time a Target tolerates over its max duration before it cuts an upload.
const uploadGrace = 10 * time.Second

// Limits are the Target's own bounds. Use DefaultLimits and change fields.
type Limits struct {
	MaxDuration time.Duration // warmup + duration of one transfer
}

// DefaultLimits are the Target defaults (flags of cmd/target).
func DefaultLimits() Limits {
	return Limits{MaxDuration: DefaultMaxDuration}
}

func (l Limits) Validate() error {
	if l.MaxDuration <= 0 || l.MaxDuration > MaxDuration {
		return fmt.Errorf("max duration must be 0..%v", MaxDuration)
	}
	return nil
}

// MaxRequest is the longest single request (a transfer plus the upload grace). Server read/write
// timeouts must be above it, so the handler, not the server, decides.
func (l Limits) MaxRequest() time.Duration { return l.MaxDuration + uploadGrace }

// Target is the server side counterpart of Download / Upload / Latency.
//
//	t := NewTarget(payload, DefaultLimits())
//	srv := &http.Server{Handler: t.Handler(), ...}
//
// One transfer runs at a time: a download or upload that arrives while another one runs gets
// 429, so two measurements never share the link. Pings are not limited.
type Target struct {
	payload []byte
	lim     Limits
	busy    sync.Mutex // held for the whole transfer
}

// NewTarget panics on invalid limits (a programming error: cmd/target validates its flags).
func NewTarget(payload []byte, lim Limits) *Target {
	if err := lim.Validate(); err != nil {
		panic("measurement: " + err.Error())
	}
	if len(payload) == 0 {
		panic("measurement: empty payload")
	}
	return &Target{payload: payload, lim: lim}
}

// Handler returns the Client <-> Target contract.
func (t *Target) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", t.ServePing)
	mux.Handle("GET /download", t.exclusive(t.ServeDownload))
	mux.Handle("POST /upload", t.exclusive(t.ServeUpload))
	return mux
}

// exclusive runs h only when no other transfer runs, otherwise answers 429.
func (t *Target) exclusive(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.busy.TryLock() {
			http.Error(w, "target busy", http.StatusTooManyRequests)
			return
		}
		defer t.busy.Unlock()
		h(w, r)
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
// Missing/invalid/<=0/>max duration -> 400.
func (t *Target) ServeDownload(w http.ResponseWriter, r *http.Request) {
	d, err := parseDuration(r, "duration", false, t.lim.MaxDuration)
	if err != nil {
		http.Error(w, "invalid duration", http.StatusBadRequest)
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
			return // client gone, no trailer
		}
		off = (off + n) % len(t.payload)
	}
	w.Header().Set(SentBytesHeader, strconv.FormatInt(sent, 10))
}

// ServeUpload measures received bytes (receiver side) and responds JSON
// {bytes, elapsed_ns, warmup_bytes, warmup_ns}.
// Clock starts at the first body byte (TLS handshake and headers excluded),
// bytes before start+warmup are discarded. ?warmup= is optional (default 0).
// The body is cut (400) at the Target's max duration + uploadGrace: data still arriving that
// long after the first byte, or a read still blocked that long after the request started.
func (t *Target) ServeUpload(w http.ResponseWriter, r *http.Request) {
	warmup, err := parseDuration(r, "warmup", true, t.lim.MaxDuration)
	if err != nil {
		http.Error(w, "invalid warmup", http.StatusBadRequest)
		return
	}
	limit := t.lim.MaxRequest()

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
				http.Error(w, "upload too long", http.StatusBadRequest)
				return
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			rejectLate(w, cutoff)
			return // client gone or broken body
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
