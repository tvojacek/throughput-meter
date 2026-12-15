package measurement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testClock is a settable clock, safe for the lease timer goroutine.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func testSessionLease(lim Limits) (*sessionLease, *testClock) {
	c := &testClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	l := newSessionLease(lim)
	l.now = c.now
	return l, c
}

func allPlan() plan {
	return plan{latency: true, download: true, upload: true, pings: 2, pingInterval: 10 * time.Millisecond,
		duration: time.Second, grace: 3 * time.Second}
}

func TestLimitsParsePlan(t *testing.T) {
	lim := DefaultLimits()
	ok := SessionRequest{Tests: AllKinds, Pings: 10, PingInterval: dur100ms, Warmup: "1s", Duration: "5s"}
	tests := []struct {
		name    string
		mod     func(*SessionRequest)
		lim     func(*Limits)
		wantErr string
		check   func(*testing.T, plan)
	}{
		{name: "ok", check: func(t *testing.T, p plan) {
			if !p.latency || !p.download || !p.upload || p.pings != 10 || p.pingInterval != 100*time.Millisecond ||
				p.warmup != time.Second || p.duration != 5*time.Second || p.grace != lim.Grace {
				t.Fatalf("plan %+v", p)
			}
		}},
		{name: "no tests", mod: func(r *SessionRequest) { r.Tests = nil }, wantErr: "tests are required"},
		{name: "unknown test", mod: func(r *SessionRequest) { r.Tests = []Kind{"jitter"} }, wantErr: "unknown test"},
		{name: "latency without interval", mod: func(r *SessionRequest) { r.PingInterval = "" }, wantErr: "ping_interval is required"},
		{name: "interval below minimum", mod: func(r *SessionRequest) { r.PingInterval = "1ms" }, wantErr: errBelowTargetMinimum},
		{name: "back-to-back refused by default", mod: func(r *SessionRequest) { r.PingInterval = "0s" }, wantErr: errBelowTargetMinimum},
		{name: "back-to-back allowed with min 0", mod: func(r *SessionRequest) { r.PingInterval = "0s" },
			lim: func(l *Limits) { l.MinPingInterval = 0 }},
		{name: "too many pings", mod: func(r *SessionRequest) { r.Pings = lim.MaxPings + 1 }, wantErr: "pings must be"},
		{name: "interval above idle timeout", mod: func(r *SessionRequest) { r.Pings, r.PingInterval = 1, "15s" }},
		{name: "interval over max latency", mod: func(r *SessionRequest) { r.Pings, r.PingInterval = 1, "21s" }, wantErr: "exceeds target max latency"},
		{name: "latency over max", mod: func(r *SessionRequest) { r.Pings, r.PingInterval = 201, dur100ms }, wantErr: "exceeds target max latency"},
		{name: "transfer without duration", mod: func(r *SessionRequest) { r.Duration = "" }, wantErr: "duration must be positive"},
		{name: "transfer over max", mod: func(r *SessionRequest) { r.Warmup, r.Duration = "1s", "30s" }, wantErr: "warmup + duration"},
		{name: "longer transfer with raised max", mod: func(r *SessionRequest) { r.Warmup, r.Duration = "10s", "2m" },
			lim: func(l *Limits) { l.MaxDuration = 5 * time.Minute }},
		{name: "sum overflows", mod: func(r *SessionRequest) { r.Warmup, r.Duration = "2000000h", "2000000h" }, wantErr: "warmup + duration"},
		{name: "latency only ignores durations", mod: func(r *SessionRequest) { r.Tests, r.Duration = []Kind{KindLatency}, "" }},
		{name: "grace raised to default", mod: func(r *SessionRequest) { r.Grace = "1s" },
			check: func(t *testing.T, p plan) {
				if p.grace != lim.Grace {
					t.Fatalf("grace %v", p.grace)
				}
			}},
		{name: "grace capped", mod: func(r *SessionRequest) { r.Grace = "1m" },
			check: func(t *testing.T, p plan) {
				if p.grace != lim.MaxGrace {
					t.Fatalf("grace %v", p.grace)
				}
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, l := ok, lim
			req.Tests = append([]Kind(nil), ok.Tests...)
			if tc.mod != nil {
				tc.mod(&req)
			}
			if tc.lim != nil {
				tc.lim(&l)
			}
			p, err := l.parsePlan(req)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.check != nil {
				tc.check(t, p)
			}
		})
	}
}

func TestLimitsMaxLife(t *testing.T) {
	lim := DefaultLimits()
	p := plan{latency: true, upload: true, warmup: time.Second, duration: 5 * time.Second, grace: 3 * time.Second}
	// setup 5s + latency 20s + grace 3s + one transfer 9s
	if got := lim.maxLife(p); got != 37*time.Second {
		t.Fatalf("max life %v", got)
	}
}

func TestSessionOneAtATime(t *testing.T) {
	l, _ := testSessionLease(DefaultLimits())
	s, _ := l.open("client-a", allPlan())
	if s == nil {
		t.Fatal("free target refused a session")
	}
	if other, retry := l.open("client-b", allPlan()); other != nil || retry <= 0 {
		t.Fatalf("second session opened (retry %v)", retry)
	}
	if code, _ := l.close(s.token, "client-b", nil, false); code != 423 {
		t.Fatalf("close by another client: %d", code)
	}
	if code, _ := l.close(s.token, "client-a", nil, false); code != 204 {
		t.Fatalf("close: %d", code)
	}
	if code, _ := l.close(s.token, "client-a", nil, false); code != 204 {
		t.Fatalf("repeated close: %d", code)
	}
	// clean close: no drain
	if s2, _ := l.open("client-b", allPlan()); s2 == nil {
		t.Fatal("not free after a clean close")
	}
}

// A close after a subtest failed on the client drains: the Target's handler may have
// ended cleanly with data still in its send buffer.
func TestAbortedCloseDrains(t *testing.T) {
	l, clock := testSessionLease(DefaultLimits())
	s, _ := l.open("a", allPlan())
	if code, _ := l.close(s.token, "a", nil, true); code != 204 {
		t.Fatalf("close: %d", code)
	}
	if next, retry := l.open("b", allPlan()); next != nil || retry <= 0 {
		t.Fatalf("opened right after an aborted close (retry %v), want drain", retry)
	}
	clock.add(DefaultLimits().Drain)
	if next, _ := l.open("b", allPlan()); next == nil {
		t.Fatal("not free after the drain")
	}
}

// A request that finds its session expired gets 410 on its own connection: the expiry
// resets the session's other connections, not the one that must carry the answer.
func TestExpiryKeepsRequestConnection(t *testing.T) {
	l, clock := testSessionLease(DefaultLimits())
	s, _ := l.open("c", allPlan())
	conn, peer := net.Pipe()
	defer peer.Close()
	got, code, _ := l.enter(s.token, "c", KindLatency, conn)
	if got == nil {
		t.Fatalf("ping: %d", code)
	}
	l.exit(got, false)
	clock.add(time.Minute) // past the idle timeout, before the timer ran
	if got, code, _ := l.enter(s.token, "c", KindLatency, conn); got != nil || code != 410 {
		t.Fatalf("after expiry: %d, want 410", code)
	}
	// still open: a write reaches the peer
	go func() { _, _ = conn.Write([]byte{1}) }()
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != nil {
		t.Fatalf("request connection was closed by the expiry: %v", err)
	}
	conn.Close()
}

// A pause in the latency phase must not buy a burst: after it, at most two pings
// come back-to-back, then the minimum interval applies again.
func TestSessionPingPauseNoBurst(t *testing.T) {
	l, clock := testSessionLease(DefaultLimits())
	p := allPlan()
	p.pings = 1000
	p.pingInterval = 20 * time.Millisecond
	s, _ := l.open("c", p)
	admitted := 0
	for i := 0; i < 1000; i++ {
		if i == 1 {
			clock.add(9 * time.Second)
		}
		got, _, _ := l.enter(s.token, "c", KindLatency, nil)
		if got != nil {
			l.exit(got, false)
			admitted++
		}
		clock.add(100 * time.Microsecond)
	}
	// untimed ping + two on the credit + one per 10ms over the remaining ~100ms
	if admitted > 15 {
		t.Fatalf("admitted %d pings sent 0.1ms apart after a pause", admitted)
	}
}

func TestSessionEnforcesPlan(t *testing.T) {
	l, clock := testSessionLease(DefaultLimits())
	p := allPlan()
	p.upload = false
	s, _ := l.open("c", p)
	enter := func(k Kind) int {
		got, code, _ := l.enter(s.token, "c", k, nil)
		if got != nil {
			l.exit(got, false)
			return 200
		}
		return code
	}
	if got, code, _ := l.enter("", "c", KindLatency, nil); got != nil || code != 423 {
		t.Fatalf("no token: %d", code)
	}
	if got, code, _ := l.enter(s.token, "other", KindLatency, nil); got != nil || code != 423 {
		t.Fatalf("other owner: %d", code)
	}
	// pings: untimed first + 2 planned
	if c := enter(KindLatency); c != 200 {
		t.Fatalf("ping 1: %d", c)
	}
	// the first timed ping may follow at once (sent after a slow handshake)
	clock.add(time.Millisecond)
	if c := enter(KindLatency); c != 200 {
		t.Fatalf("ping 2, 1ms later: %d", c)
	}
	// the second timed ping needs one minimum interval since the first ping
	clock.add(time.Millisecond)
	if c := enter(KindLatency); c != 429 {
		t.Fatalf("ping 3, 2ms after the first: %d, want 429", c)
	}
	clock.add(8 * time.Millisecond)
	if c := enter(KindLatency); c != 200 {
		t.Fatalf("ping 3, 10ms after the first: %d", c)
	}
	clock.add(10 * time.Millisecond)
	if c := enter(KindLatency); c != 409 {
		t.Fatalf("ping over plan: %d, want 409", c)
	}
	if c := enter(KindUpload); c != 409 {
		t.Fatalf("unplanned upload: %d, want 409", c)
	}
	first, code, _ := l.enter(s.token, "c", KindDownload, nil)
	if first == nil {
		t.Fatalf("download: %d", code)
	}
	if got, code, _ := l.enter(s.token, "c", KindLatency, nil); got != nil || code != 409 {
		t.Fatalf("request while another is active: %d", code)
	}
	l.exit(first, false)
	if c := enter(KindDownload); c != 409 {
		t.Fatalf("second download: %d, want 409", c)
	}
}

func TestSessionMaxLatency(t *testing.T) {
	lim := DefaultLimits()
	lim.IdleTimeout = time.Minute // longer than max latency, so only the latency limit applies
	l, clock := testSessionLease(lim)
	p := allPlan()
	p.pings = 100
	s, _ := l.open("c", p)
	if got, _, _ := l.enter(s.token, "c", KindLatency, nil); got == nil {
		t.Fatal("first ping refused")
	} else {
		l.exit(got, false)
	}
	// a plan at the limit runs a little longer (RTT, server time): the grace covers it
	clock.add(lim.MaxLatency + time.Millisecond)
	if got, code, _ := l.enter(s.token, "c", KindLatency, nil); got == nil {
		t.Fatalf("ping just after max latency: %d, want it within the grace", code)
	} else {
		l.exit(got, false)
	}
	clock.add(p.grace)
	if got, code, _ := l.enter(s.token, "c", KindLatency, nil); got != nil || code != 409 {
		t.Fatalf("ping after max latency + grace: %d, want 409", code)
	}
}

func TestSessionIdleTimeoutAndDrain(t *testing.T) {
	lim := DefaultLimits()
	l, clock := testSessionLease(lim)
	s, _ := l.open("a", allPlan())

	clock.add(lim.IdleTimeout - time.Millisecond)
	if other, _ := l.open("b", allPlan()); other != nil {
		t.Fatal("opened before idle timeout")
	}
	clock.add(time.Millisecond)
	other, retry := l.open("b", allPlan())
	if other != nil || retry != lim.Drain {
		t.Fatalf("during drain: session %v, retry %v (want %v)", other != nil, retry, lim.Drain)
	}
	if got, code, msg := l.enter(s.token, "a", KindLatency, nil); got != nil || code != 410 || !strings.Contains(msg, "idle timeout") {
		t.Fatalf("late request: %d %q", code, msg)
	}
	clock.add(lim.Drain)
	if other, _ := l.open("b", allPlan()); other == nil {
		t.Fatal("not free after drain")
	}
}

// While pings are due, the gap between two pings is not idle: a ping interval longer than the
// idle timeout keeps the session. After the last ping the idle timeout applies again.
func TestSessionIdleWaitsForDuePings(t *testing.T) {
	lim := DefaultLimits()
	lim.MaxLatency = time.Minute
	p := allPlan()
	p.pingInterval = 15 * time.Second // > IdleTimeout (10s)
	l, clock := testSessionLease(lim)
	s, _ := l.open("a", p)
	ping := func() {
		t.Helper()
		got, code, msg := l.enter(s.token, "a", KindLatency, nil)
		if got == nil {
			t.Fatalf("ping: %d %s", code, msg)
		}
		l.exit(got, false)
	}
	for range p.pings + 1 { // untimed + timed
		ping()
		clock.add(p.pingInterval)
	}
	// the last ping was 15s ago: no ping due any more, so the plain idle timeout has passed
	if got, code, _ := l.enter(s.token, "a", KindDownload, nil); got != nil || code != 410 {
		t.Fatalf("after the last ping: %d, want 410 (idle)", code)
	}
}

// A request in progress keeps the session past its idle timeout, but not past max lifetime.
func TestSessionActiveIgnoresIdleNotMaxLife(t *testing.T) {
	lim := DefaultLimits()
	l, clock := testSessionLease(lim)
	s, _ := l.open("a", allPlan())
	got, _, _ := l.enter(s.token, "a", KindDownload, nil)

	clock.add(lim.IdleTimeout * 2)
	if other, _ := l.open("b", allPlan()); other != nil {
		t.Fatal("active session ended by idle timeout")
	}
	clock.add(lim.maxLife(allPlan()))
	if other, _ := l.open("b", allPlan()); other != nil {
		t.Fatal("opened without drain")
	}
	if code, msg := l.close(s.token, "a", nil, false); code != 204 || msg != "" {
		t.Fatalf("close after revoke: %d %q", code, msg)
	}
	l.exit(got, true) // the handler ends after the revoke: must not touch the new state
	clock.add(lim.Drain)
	if other, _ := l.open("b", allPlan()); other == nil {
		t.Fatal("not free after drain")
	}
}

// After an aborted request the close drains before the next session.
func TestSessionDirtyCloseDrains(t *testing.T) {
	lim := DefaultLimits()
	l, clock := testSessionLease(lim)
	s, _ := l.open("a", allPlan())
	got, _, _ := l.enter(s.token, "a", KindUpload, nil)
	l.exit(got, true)
	if code, _ := l.close(s.token, "a", nil, false); code != 204 {
		t.Fatalf("close: %d", code)
	}
	if other, retry := l.open("b", allPlan()); other != nil || retry != lim.Drain {
		t.Fatalf("dirty close did not drain: retry %v", retry)
	}
	clock.add(lim.Drain)
	if other, _ := l.open("b", allPlan()); other == nil {
		t.Fatal("not free after drain")
	}
}

// --- over HTTP ---

func postSession(t *testing.T, url string, req SessionRequest) (*http.Response, SessionGrant) {
	t.Helper()
	body, _ := json.Marshal(req)
	resp, err := postCtx(t.Context(), http.DefaultClient, url+"/session", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var g SessionGrant
	if resp.StatusCode == http.StatusCreated {
		if err := json.NewDecoder(resp.Body).Decode(&g); err != nil {
			t.Fatal(err)
		}
	}
	return resp, g
}

func get(t *testing.T, url, token string) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set(SessionHeader, token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// A client gives up a download (its deadline passed) and starts the upload before the Target
// noticed: the Target resets the abandoned download, admits the upload and marks the session
// dirty, so DELETE drains.
func TestNextRequestEndsAbandonedOne(t *testing.T) {
	payload := testPayload(t)
	lim := testLimits()
	srv, _ := startTarget(t, payload, lim)
	resp, g := postSession(t, srv.URL, SessionRequest{Tests: []Kind{KindDownload, KindUpload}, Duration: dur20s})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("open: %d", resp.StatusCode)
	}
	// the download is never read: the Target stays blocked in Write and does not notice
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/download?duration=20s", nil)
	req.Header.Set(SessionHeader, g.Token)
	dl, err := NewClient(nil).Do(req) //nolint:bodyclose // Body is closed by the defer below; bodyclose does not follow the err check
	if err != nil {
		t.Fatal(err)
		return
	}
	defer dl.Body.Close()

	req, _ = http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/upload", bytes.NewReader(payload[:64<<10]))
	req.Header.Set(SessionHeader, g.Token)
	start := time.Now()
	up, err := NewClient(nil).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	up.Body.Close()
	if up.StatusCode != http.StatusOK {
		t.Fatalf("upload after an abandoned download: %d, want 200", up.StatusCode)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("upload waited %v for the abandoned download", d)
	}
	// the download connection was reset: reading ends with an error well before 20s. The RST
	// is not retransmitted and macOS loopback may drop it (see
	// TestCloseDuringTransferResetsAndDrains); then the buffered data drains and no more
	// arrives, which a client's data timeout ends. Both endings are accepted.
	var read atomic.Int64
	readDone := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, progressReader{dl.Body, &read}); readDone <- err }()
	const stall = 2 * time.Second
	last, lastAt, deadline := int64(-1), time.Now(), time.After(10*time.Second)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
wait:
	for {
		select {
		case err := <-readDone:
			if err == nil {
				t.Fatal("abandoned download ended cleanly")
			}
			break wait
		case <-tick.C:
			if n := read.Load(); n != last {
				last, lastAt = n, time.Now()
			} else if time.Since(lastAt) > stall {
				t.Logf("reset lost, no data for %v after %d bytes", stall, n)
				break wait
			}
		case <-deadline:
			t.Fatal("abandoned download still sending")
		}
	}
	closeSession(NewClient(nil), srv.URL, g.Token, false)
	resp, _ = postSession(t, srv.URL, latencyOnly)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("after a dirty session: %d, want 429 (drain)", resp.StatusCode)
	}
}

// progressReader counts the bytes read through it.
type progressReader struct {
	r io.Reader
	n *atomic.Int64
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.n.Add(int64(n))
	return n, err
}

var latencyOnly = SessionRequest{Tests: []Kind{KindLatency}, Pings: 5, PingInterval: "10ms"}

// The plan is decoded strictly: a typo in a field name or data after the plan is a 400,
// not a silently ignored limit.
func TestSessionStrictDecode(t *testing.T) {
	const plan = `{"tests":["latency"],"pings":5,"ping_interval":"10ms"}`
	tests := []struct {
		name, body string
		status     int
		wantMsg    string
	}{
		{"unknown field", `{"tests":["latency"],"pings":5,"ping_interval":"10ms","bogus":1}`, http.StatusBadRequest, "unknown field"},
		{"trailing garbage", plan + "x", http.StatusBadRequest, "unexpected data after JSON value"},
		{"trailing newline", plan + "\n", http.StatusCreated, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := startTarget(t, testPayload(t), DefaultLimits())
			resp, err := postCtx(t.Context(), http.DefaultClient, srv.URL+"/session", "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			msg, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != tc.status || !strings.Contains(string(msg), tc.wantMsg) {
				t.Fatalf("got %d %q, want %d mentioning %q", resp.StatusCode, msg, tc.status, tc.wantMsg)
			}
		})
	}
}

// Latency is protected: without the session's token nobody can ping or open a session.
func TestTargetProtectsLatency(t *testing.T) {
	srv, _ := startTarget(t, testPayload(t), DefaultLimits())
	if c := get(t, srv.URL+"/ping", ""); c != http.StatusLocked {
		t.Fatalf("ping without session: %d, want 423", c)
	}
	resp, g := postSession(t, srv.URL, latencyOnly)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || g.Token == "" || g.Grace != "3s" || g.MaxLatency != dur20s {
		t.Fatalf("open: %d %+v", resp.StatusCode, g)
	}
	if c := get(t, srv.URL+"/ping", ""); c != http.StatusLocked {
		t.Fatalf("ping without token during session: %d, want 423", c)
	}
	if c := get(t, srv.URL+"/ping", g.Token); c != http.StatusOK {
		t.Fatalf("ping with token: %d", c)
	}
	resp, _ = postSession(t, srv.URL, latencyOnly)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("second session: %d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	resp, _ = postSession(t, srv.URL, SessionRequest{Tests: []Kind{KindLatency}, Pings: 5, PingInterval: "0s"})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("plan below min interval: %d, want 400", resp.StatusCode)
	}
}

// The session holds the Target between subtests: another client cannot get in.
func TestRunHoldsTargetForWholeRun(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, DefaultLimits())
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, Pings: 2, PingInterval: 20 * time.Millisecond}
	events := make(chan Event)
	var busy []int
	done := make(chan struct{})
	go func() {
		defer close(done)
		for e := range events {
			// between subtests; after the last one Run closes the session
			// not postSession: t.Fatal here would end the goroutine without the ack and hang Run
			if e.Phase == Finished && e.Kind != KindUpload {
				body, _ := json.Marshal(latencyOnly)
				resp, err := postCtx(t.Context(), http.DefaultClient, srv.URL+"/session", "application/json", bytes.NewReader(body))
				if err != nil {
					t.Error(err)
					busy = append(busy, 0)
				} else {
					busy = append(busy, resp.StatusCode)
					resp.Body.Close()
				}
			}
			e.Ack()
		}
	}()
	res, err := Run(context.Background(), NewClient(nil), cfg, payload, nil, events)
	close(events)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range res.Tests {
		if s.Err != nil {
			t.Fatalf("%s: %v", s.Kind, s.Err)
		}
	}
	if len(busy) != 2 {
		t.Fatalf("checked %d gaps between subtests, want 2", len(busy))
	}
	for i, c := range busy {
		if c != http.StatusTooManyRequests {
			t.Fatalf("other client after subtest %d: %d, want 429", i+1, c)
		}
	}
	// closed after the run: free again
	resp, _ := postSession(t, srv.URL, latencyOnly)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("after run: %d", resp.StatusCode)
	}
}

// Busy Target or refused plan: every subtest fails with stage lease, nothing is sent.
func TestRunWithoutSession(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, DefaultLimits())
	cases := map[string]struct {
		cfg     RunConfig
		hold    bool
		wantMsg string
	}{
		"busy":             {RunConfig{Duration: 100 * time.Millisecond, PingInterval: 10 * time.Millisecond, LeaseWait: 1500 * time.Millisecond}, true, "target busy"},
		"interval refused": {RunConfig{Duration: 100 * time.Millisecond}, false, errBelowTargetMinimum},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if tc.hold {
				resp, g := postSession(t, srv.URL, latencyOnly)
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusCreated {
					t.Fatalf("hold: %d", resp.StatusCode)
				}
				defer closeSession(NewClient(nil), srv.URL, g.Token, false)
			}
			tc.cfg.BaseURL = srv.URL
			res, err := Run(context.Background(), NewClient(nil), tc.cfg, payload, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Tests) != 3 {
				t.Fatalf("%d results, want 3", len(res.Tests))
			}
			for _, s := range res.Tests {
				var se *StageError
				if !errors.As(s.Err, &se) || se.Stage != StageLease || !strings.Contains(se.Error(), tc.wantMsg) {
					t.Fatalf("%s: %v, want stage lease %q", s.Kind, s.Err, tc.wantMsg)
				}
			}
		})
	}
}

// The Target grants a session but its 201 is lost: the client retries, waits out the orphan
// (idle timeout + drain) like a busy Target, and the run succeeds.
func TestRunRetriesLostSessionGrant(t *testing.T) {
	payload := testPayload(t)
	lim := testLimits()
	lim.IdleTimeout, lim.Drain = 300*time.Millisecond, 100*time.Millisecond
	tg := NewTarget(payload, lim)
	h := tg.Handler()
	var lost atomic.Bool
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/session" && lost.CompareAndSwap(false, true) {
			h.ServeHTTP(httptest.NewRecorder(), r) // granted on the Target...
			conn, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				conn.Close() // ...but the client never sees the 201
			}
			return
		}
		h.ServeHTTP(w, r)
	}))
	srv.Config.ConnContext = tg.ConnContext
	srv.Start()
	t.Cleanup(srv.Close)

	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, LeaseWait: 5 * time.Second}
	res, err := Run(context.Background(), NewClient(nil), cfg, payload, []Kind{KindDownload}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !lost.Load() {
		t.Fatal("grant was not dropped")
	}
	if sub, _ := res.Get(KindDownload); sub.Err != nil {
		t.Fatalf("download after a lost grant: %v", sub.Err)
	}
}

// A Target that refuses connections is reported with the network error, not as busy, even
// when the lease wait runs out before the retries do.
func TestOpenSessionNetErrorNotBusy(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listens any more
	cfg := RunConfig{BaseURL: url, Duration: 100 * time.Millisecond, LeaseWait: 500 * time.Millisecond}
	_, err := openSession(t.Context(), NewClient(nil), cfg, []Kind{KindDownload})
	if !errors.Is(err, errOpenNet) || strings.Contains(err.Error(), "busy") {
		t.Fatalf("got %v, want the network error", err)
	}
}

// A 201 whose grant cannot be parsed still frees the session it carries.
func TestBadGrantClosesSession(t *testing.T) {
	var deleted atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"tok","grace":"3s"}`)) // no max_latency
		case http.MethodDelete:
			deleted.Store(r.Header.Get(SessionHeader))
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}
	if _, err := openSession(t.Context(), NewClient(nil), cfg, []Kind{KindDownload}); err == nil {
		t.Fatal("bad grant accepted")
	}
	if got, _ := deleted.Load().(string); got != "tok" {
		t.Fatalf("DELETE with token %q, want tok", got)
	}
}

// firstByte wraps a transport and closes first when a response body delivers its first byte.
type firstByte struct {
	http.RoundTripper
	first chan struct{}
	once  sync.Once
}

func (f *firstByte) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := f.RoundTripper.RoundTrip(r)
	if err == nil {
		resp.Body = &firstByteBody{resp.Body, f}
	}
	return resp, err
}

type firstByteBody struct {
	io.ReadCloser
	f *firstByte
}

func (b *firstByteBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.f.once.Do(func() { close(b.f.first) })
	}
	return n, err
}

// Closing a session during a transfer resets its connection: the Target's handler ends at
// once, the download fails, and the lease drains before the next session.
//
// The reset (TCP RST) is not guaranteed to reach the client: it is never retransmitted and
// macOS loopback drops it often (up to a third of runs, race detector on). The client's
// data timeout then ends the download, so both endings are accepted, but within
// DefaultDataTimeout + 2s, far below the 20s the download was asked for.
func TestCloseDuringTransferResetsAndDrains(t *testing.T) {
	payload := testPayload(t)
	lim := DefaultLimits()
	lim.Drain = time.Second
	tg := NewTarget(payload, lim)
	handlerDone := make(chan time.Time, 1)
	h := tg.Handler()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/download" {
			defer func() { handlerDone <- time.Now() }()
		}
		h.ServeHTTP(w, r)
	}))
	srv.Config.ConnContext = tg.ConnContext
	srv.Start()
	t.Cleanup(srv.Close)

	resp, g := postSession(t, srv.URL, SessionRequest{Tests: []Kind{KindDownload}, Duration: dur20s})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("open: %d", resp.StatusCode)
	}
	client := NewClient(nil)
	fb := &firstByte{RoundTripper: client.Transport, first: make(chan struct{})}
	client.Transport = fb
	errc := make(chan error, 1)
	go func() {
		ctx := withSession(context.Background(), g.Token)
		_, _, err := Download(ctx, client, RunConfig{BaseURL: srv.URL, Duration: 20 * time.Second})
		errc <- err
	}()
	// the transfer is running (admitted by the session), not just requested
	select {
	case <-fb.first:
	case <-time.After(10 * time.Second):
		t.Fatal("download received no data")
	}

	closed := time.Now()
	closeSession(NewClient(nil), srv.URL, g.Token, false) // request still active -> revoke
	select {
	case at := <-handlerDone:
		if d := at.Sub(closed); d > time.Second {
			t.Fatalf("target handler ended %v after the close, want at once", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("target handler still running after the close")
	}
	resp, _ = postSession(t, srv.URL, latencyOnly)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("during drain: %d, want 429", resp.StatusCode)
	}

	limit := DefaultDataTimeout + 2*time.Second
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("download should fail after the session was revoked")
		}
		if errors.Is(err, ErrDataTimeout) {
			t.Logf("reset lost, ended by the data timeout after %v: %v", time.Since(closed), err)
		}
	case <-time.After(limit):
		t.Fatalf("download not stopped within %v of the close", limit)
	}
	// the drain counts from the revoke, a little after the close: poll past its end
	time.Sleep(time.Until(closed.Add(lim.Drain)))
	for deadline := time.Now().Add(2 * time.Second); ; {
		resp, _ = postSession(t, srv.URL, latencyOnly)
		resp.Body.Close()
		if resp.StatusCode == http.StatusCreated {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after drain: %d", resp.StatusCode)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Pings are spaced by the interval, one at a time.
func TestLatencyInterval(t *testing.T) {
	srv := startPlain(t, testPayload(t))
	start := time.Now()
	stats, _, err := latency(context.Background(), NewClient(nil), srv.URL, 3, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Samples) != 3 {
		t.Fatalf("%d samples", len(stats.Samples))
	}
	// untimed first ping + 3 timed ones = 3 gaps of 50ms
	if el := time.Since(start); el < 150*time.Millisecond || el > time.Second {
		t.Fatalf("took %v, want about 150ms", el)
	}
}
