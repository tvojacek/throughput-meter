package measurement

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// A session is the Target's lease for one whole run (latency, download, upload).
//
//	POST   /session  {plan}       -> 201 {token, grace, ...}; 429 + Retry-After while busy
//	GET    /ping      X-Session   (latency is protected too)
//	GET    /download  X-Session
//	POST   /upload    X-Session
//	DELETE /session   X-Session   -> 204
//
// Only one session exists at a time. Its plan (tests, pings, ping interval, durations,
// grace) is checked against Limits when it opens and enforced while it runs.
//
// When a session ends:
//   - DELETE after clean requests: freed at once. The client sends DELETE only after it
//     received everything (download body and trailer, upload result), so no data is in flight.
//   - DELETE after an aborted request (dirty session), idle timeout, or max lifetime: every
//     connection of the session is reset (RST discards the Target's send buffer), and the
//     lease stays taken for Limits.Drain so that packets still on the wire die out.

// SessionHeader carries the session token on every measurement request.
const SessionHeader = "X-Session"

// sessionSetup is the part of a session's max lifetime not spent in subtests:
// session open/close round trips, connection setup, gaps between subtests.
const sessionSetup = 5 * time.Second

// Limits are the Target's own bounds for a session. Use DefaultLimits and change fields;
// a zero value is meaningful (MinPingInterval 0 allows back-to-back pings).
type Limits struct {
	MinPingInterval time.Duration // shortest gap between two pings of a session; 0 = back-to-back allowed
	MaxPings        int           // timed pings per session
	MaxLatency      time.Duration // planned latency phase (pings x interval); the phase may run its grace longer
	MaxDuration     time.Duration // warmup + duration of one transfer
	Grace           time.Duration // per transfer and for the latency phase, used when the client asks for none or less
	MaxGrace        time.Duration // upper bound of a client-requested grace
	IdleTimeout     time.Duration // session ends after this long with no request in progress (plus the ping interval while pings are due)
	Drain           time.Duration // lease stays taken this long after an abnormal end
}

// DefaultLimits are the Target defaults (flags of cmd/target).
func DefaultLimits() Limits {
	return Limits{
		MinPingInterval: 10 * time.Millisecond,
		MaxPings:        1000,
		MaxLatency:      20 * time.Second,
		MaxDuration:     DefaultMaxDuration,
		Grace:           3 * time.Second,
		MaxGrace:        30 * time.Second,
		IdleTimeout:     10 * time.Second,
		Drain:           2 * time.Second,
	}
}

//nolint:gocyclo // validation is one flat list of independent checks; splitting it hides nothing
func (l Limits) Validate() error {
	switch {
	case l.MinPingInterval < 0:
		return errors.New("min ping interval must not be negative")
	case l.MaxPings < 1 || l.MaxPings > MaxPings:
		return fmt.Errorf("max pings must be 1..%d", MaxPings)
	case l.MaxLatency <= 0 || l.MaxLatency > MaxDuration:
		return fmt.Errorf("max latency must be 0..%v", MaxDuration)
	case l.MaxDuration <= 0 || l.MaxDuration > MaxDuration:
		return fmt.Errorf("max duration must be 0..%v", MaxDuration)
	case l.Grace <= 0:
		return errors.New("grace must be positive")
	case l.MaxGrace < l.Grace || l.MaxGrace > l.MaxDuration:
		return errors.New("max grace must be between grace and max duration")
	case l.IdleTimeout <= 0:
		return errors.New("idle timeout must be positive")
	case l.Drain < 0:
		return errors.New("drain must not be negative")
	}
	return nil
}

// MaxRequest is the longest single request a session allows (a transfer with the largest
// grace). Server read/write timeouts must be above it, so the session, not the server, decides.
func (l Limits) MaxRequest() time.Duration { return l.MaxDuration + l.MaxGrace }

// SessionRequest is the body of POST /session: the plan of one run.
// Durations use Go syntax ("5s", "100ms").
type SessionRequest struct {
	Tests        []Kind `json:"tests"`
	Pings        int    `json:"pings,omitempty"`         // timed pings, with latency
	PingInterval string `json:"ping_interval,omitempty"` // required with latency; "0s" = back-to-back
	Warmup       string `json:"warmup,omitempty"`        // default 0
	Duration     string `json:"duration,omitempty"`      // required with download/upload
	Grace        string `json:"grace,omitempty"`         // default: the Target's grace
}

// SessionGrant is the 201 response of POST /session. The client uses Grace and MaxLatency
// (not what it asked for) for its own deadlines.
type SessionGrant struct {
	Token       string    `json:"token"`
	Grace       string    `json:"grace"`
	MaxLatency  string    `json:"max_latency"`
	IdleTimeout string    `json:"idle_timeout"`
	MaxUntil    time.Time `json:"max_until"`
}

// plan is a validated SessionRequest.
type plan struct {
	latency, download, upload bool
	pings                     int
	pingInterval              time.Duration
	warmup, duration, grace   time.Duration
}

func parseDur(name, s string, def time.Duration) (time.Duration, error) {
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return d, nil
}

// parsePlan checks a session request against the limits.
func (l Limits) parsePlan(req SessionRequest) (plan, error) {
	if len(req.Tests) == 0 {
		return plan{}, errors.New("tests are required")
	}
	if err := ValidateKinds(req.Tests); err != nil {
		return plan{}, err
	}
	p := planKinds(req.Tests)
	if p.latency {
		if err := l.planLatency(req, &p); err != nil {
			return plan{}, err
		}
	}
	if p.download || p.upload {
		if err := l.planTransfer(req, &p); err != nil {
			return plan{}, err
		}
	}
	grace, err := parseDur("grace", req.Grace, l.Grace)
	if err != nil {
		return plan{}, err
	}
	p.grace = min(max(grace, l.Grace), l.MaxGrace)
	return p, nil
}

// planKinds sets the flags of the requested tests.
func planKinds(tests []Kind) plan {
	var p plan
	for _, k := range tests {
		switch k {
		case KindLatency:
			p.latency = true
		case KindDownload:
			p.download = true
		case KindUpload:
			p.upload = true
		}
	}
	return p
}

// planLatency fills the ping fields of p and checks them against the Target limits.
func (l Limits) planLatency(req SessionRequest, p *plan) error {
	if req.Pings < 1 || req.Pings > l.MaxPings {
		return fmt.Errorf("pings must be 1..%d", l.MaxPings)
	}
	if req.PingInterval == "" {
		return errors.New("ping_interval is required with latency")
	}
	interval, err := parseDur("ping_interval", req.PingInterval, 0)
	if err != nil {
		return err
	}
	p.pingInterval = interval
	if p.pingInterval < l.MinPingInterval {
		return fmt.Errorf("ping_interval below target minimum %v", l.MinPingInterval)
	}
	// no separate bound against the idle timeout: while pings are due the session waits
	// the interval plus the idle timeout (exit), and the phase is capped by MaxLatency
	if p.pingInterval > l.MaxLatency {
		return fmt.Errorf("ping_interval exceeds target max latency %v", l.MaxLatency)
	}
	p.pings = req.Pings
	// the untimed first ping + pings timed ones = pings gaps
	if time.Duration(p.pings)*p.pingInterval > l.MaxLatency {
		return fmt.Errorf("pings x ping_interval exceeds target max latency %v", l.MaxLatency)
	}
	return nil
}

// planTransfer fills the duration and warm-up of p and checks them against the Target limits.
func (l Limits) planTransfer(req SessionRequest, p *plan) error {
	duration, err := parseDur("duration", req.Duration, 0)
	if err != nil {
		return err
	}
	warmup, err := parseDur("warmup", req.Warmup, 0)
	if err != nil {
		return err
	}
	p.duration, p.warmup = duration, warmup
	// compared without a sum: two huge values would overflow into a negative total
	if p.duration <= 0 || p.warmup < 0 || p.duration > l.MaxDuration || p.warmup > l.MaxDuration-p.duration {
		return fmt.Errorf("duration must be positive, warmup not negative, warmup + duration <= target max %v", l.MaxDuration)
	}
	return nil
}

// maxLife is the hard limit of a session with this plan.
func (l Limits) maxLife(p plan) time.Duration {
	d := sessionSetup
	if p.latency {
		d += l.MaxLatency + p.grace
	}
	transfer := p.warmup + p.duration + p.grace
	if p.download {
		d += transfer
	}
	if p.upload {
		d += transfer
	}
	return d
}

type session struct {
	token, owner string // owner = CN of the client certificate ("" over plain HTTP)
	plan         plan
	maxUntil     time.Time
	idleUntil    time.Time     // valid while active == 0
	active       int           // requests in progress (at most 1)
	activeConn   net.Conn      // connection of the request in progress (nil over a test without one)
	done         chan struct{} // closed when the request in progress ends
	dirty        bool          // a request ended abnormally: data may be in flight
	pings        int           // pings received, the untimed first one included
	latencyStart time.Time
	pingNext     time.Time // earliest arrival of the next timed ping (rate check)
	downloads    int
	uploads      int
	conns        map[net.Conn]struct{}
}

// sessionLease holds at most one session. Its timer ends a session on idle timeout or
// max lifetime even when no request arrives.
type sessionLease struct {
	lim Limits
	now func() time.Time // replaced in tests

	mu         sync.Mutex
	cur        *session
	drainUntil time.Time // no new session before this
	lastEnded  string    // token of the last ended session (repeated DELETE, late requests)
	lastReason string
	timer      *time.Timer
}

func newSessionLease(lim Limits) *sessionLease {
	return &sessionLease{lim: lim, now: time.Now}
}

// open starts a session, or returns nil and when to retry.
func (l *sessionLease) open(owner string, p plan) (*session, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.expireLocked(now, nil)
	if l.cur != nil {
		// a normal run ends with DELETE well before its limits: poll
		return nil, time.Second
	}
	if now.Before(l.drainUntil) {
		return nil, l.drainUntil.Sub(now)
	}
	s := &session{
		token: newToken(), owner: owner, plan: p,
		maxUntil:  now.Add(l.lim.maxLife(p)),
		idleUntil: now.Add(l.lim.IdleTimeout),
		conns:     map[net.Conn]struct{}{},
	}
	l.cur = s
	l.scheduleLocked(now)
	return s, 0
}

// enter admits one request of kind k (KindLatency = a ping). On refusal it returns nil,
// the HTTP status and the reason.
func (l *sessionLease) enter(token, owner string, k Kind, conn net.Conn) (*session, int, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.expireLocked(now, conn)
	s := l.cur
	if s == nil || token == "" || token != s.token || owner != s.owner {
		if token != "" && token == l.lastEnded {
			return nil, 410, "session ended: " + l.lastReason
		}
		return nil, 423, "no session or not the session holder"
	}
	if s.active > 0 {
		return nil, 409, "another request of this session is in progress"
	}
	if code, msg := admit(l.lim, s, k, now); code != 0 {
		return nil, code, msg
	}
	s.active++
	s.activeConn, s.done = conn, make(chan struct{})
	if conn != nil {
		s.conns[conn] = struct{}{}
	}
	l.scheduleLocked(now)
	return s, 0, ""
}

// admit checks that the plan allows one more request of kind k and counts it. It returns the
// refusal status and reason, or 0 when admitted.
func admit(lim Limits, s *session, k Kind, now time.Time) (int, string) {
	switch k {
	case KindLatency:
		return admitPing(lim, s, now)
	case KindDownload:
		if !s.plan.download || s.downloads > 0 {
			return 409, "download not planned or already done"
		}
		s.downloads++
	case KindUpload:
		if !s.plan.upload || s.uploads > 0 {
			return 409, "upload not planned or already done"
		}
		s.uploads++
	}
	return 0, ""
}

// admitPing admits one ping of the latency phase. The phase is limited by MaxLatency (plus grace),
// and the timed pings by MinPingInterval.
func admitPing(lim Limits, s *session, now time.Time) (int, string) {
	if !s.plan.latency {
		return 409, "latency is not in the session plan"
	}
	if s.pings > s.plan.pings {
		return 409, "more pings than planned"
	}
	if s.pings == 0 {
		s.latencyStart = now
		s.pingNext = now
	} else {
		// the plan fits MaxLatency at the planned interval; RTT, server time and jitter
		// stretch the real phase, so it gets the same grace as a transfer
		if now.Sub(s.latencyStart) > lim.MaxLatency+s.plan.grace {
			return 409, fmt.Sprintf("latency phase exceeded target max latency %v + grace %v", lim.MaxLatency, s.plan.grace)
		}
		// a rate with one interval of credit, not a gap between two pings: a client sends
		// the next ping right after a slow response (TLS handshake of the first ping, one
		// long RTT), and jitter moves arrivals closer. The credit is capped at one interval,
		// so a pause never buys a burst: after it at most two pings come back-to-back.
		if now.Before(s.pingNext) {
			return 429, fmt.Sprintf("pings too fast, target minimum interval %v", lim.MinPingInterval)
		}
		next := s.pingNext
		if floor := now.Add(-lim.MinPingInterval); next.Before(floor) {
			next = floor
		}
		s.pingNext = next.Add(lim.MinPingInterval)
	}
	s.pings++
	return 0, ""
}

// exit ends a request admitted by enter. failed = it ended abnormally (data may be in flight).
func (l *sessionLease) exit(s *session, failed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	s.active--
	if failed {
		s.dirty = true
	}
	if s.active == 0 {
		s.activeConn = nil
		close(s.done)
	}
	if s == l.cur && s.active == 0 {
		idle := l.lim.IdleTimeout
		if s.plan.latency && s.pings > 0 && s.pings <= s.plan.pings {
			idle += s.plan.pingInterval // more pings are due: the gap between them is not idle
		}
		s.idleUntil = now.Add(idle)
	}
	l.scheduleLocked(now)
}

// abandonActive is for a request of the session holder refused because another of its requests
// is still in progress. A client runs one request at a time, so a new one on another connection
// means it gave up the old one (its deadline passed) before the Target noticed. The old
// connection is reset (nothing more is sent on it) and the session marked dirty; the returned
// channel closes when the old request has ended. nil = nothing to wait for.
func (l *sessionLease) abandonActive(token, owner string, conn net.Conn) <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.expireLocked(l.now(), conn)
	s := l.cur
	if s == nil || token == "" || token != s.token || owner != s.owner || s.active == 0 ||
		s.activeConn == nil || s.activeConn == conn {
		return nil
	}
	abortConn(s.activeConn)
	s.dirty = true
	return s.done
}

// close ends the session on the client's request. keep is the connection of the DELETE
// itself: it carries no measurement data and must deliver the 204. aborted = a subtest
// failed on the client, so data may be in flight: drain as after a dirty session.
func (l *sessionLease) close(token, owner string, keep net.Conn, aborted bool) (int, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.expireLocked(now, keep)
	s := l.cur
	if s == nil || token == "" || token != s.token || owner != s.owner {
		if token != "" && token == l.lastEnded {
			return 204, "" // already ended (repeated DELETE, or revoked before it)
		}
		return 423, "no session or not the session holder"
	}
	if s.active > 0 || s.dirty || aborted {
		l.revokeLocked(now, "closed after an aborted request", keep)
		return 204, ""
	}
	l.cur = nil
	l.lastEnded, l.lastReason = s.token, "closed"
	l.scheduleLocked(now)
	return 204, ""
}

// expireLocked revokes the current session when one of its limits passed. keep is the
// connection of the request being handled: it is idle, and must deliver the 410.
func (l *sessionLease) expireLocked(now time.Time, keep net.Conn) {
	s := l.cur
	switch {
	case s == nil:
	case !now.Before(s.maxUntil):
		l.revokeLocked(now, "max lifetime exceeded", keep)
	case s.active == 0 && !now.Before(s.idleUntil):
		l.revokeLocked(now, "idle timeout", keep)
	}
}

// revokeLocked ends the current session the hard way: reset its connections, then drain.
func (l *sessionLease) revokeLocked(now time.Time, reason string, keep net.Conn) {
	s := l.cur
	for c := range s.conns {
		if c != keep {
			abortConn(c)
		}
	}
	l.cur = nil
	l.drainUntil = now.Add(l.lim.Drain)
	l.lastEnded, l.lastReason = s.token, reason
	l.scheduleLocked(now)
}

// scheduleLocked arms the timer for the next limit of the current session.
func (l *sessionLease) scheduleLocked(now time.Time) {
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	s := l.cur
	if s == nil {
		return
	}
	at := s.maxUntil
	if s.active == 0 && s.idleUntil.Before(at) {
		at = s.idleUntil
	}
	l.timer = time.AfterFunc(at.Sub(now), l.tick)
}

func (l *sessionLease) tick() {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.expireLocked(now, nil)
	l.scheduleLocked(now)
}

func newToken() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // never fails (crypto/rand)
	return hex.EncodeToString(b)
}

// abortConn closes c with a TCP RST: unsent data in the send buffer is discarded,
// so nothing more leaves this side.
func abortConn(c net.Conn) {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	if tcp, ok := c.(*net.TCPConn); ok {
		if cerr := tcp.SetLinger(0); cerr != nil {
			slog.Debug("set linger", "err", cerr)
		}
	}
	_ = c.Close()
}

// --- client side ---

type sessionCtxKey struct{}

// withSession returns ctx whose measurement requests carry the session token.
func withSession(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, sessionCtxKey{}, token)
}

// setSession adds the token of the request's context (if any) to the request.
func setSession(req *http.Request) {
	if tok, ok := req.Context().Value(sessionCtxKey{}).(string); ok && tok != "" {
		req.Header.Set(SessionHeader, tok)
	}
}
