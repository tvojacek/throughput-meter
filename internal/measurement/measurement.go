package measurement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"
)

// DefaultPings is the number of latency samples when RunConfig.Pings is 0.
const DefaultPings = 10

// DefaultDataTimeout is how long a transfer may move no data before the Client gives up,
// when RunConfig.DataTimeout is 0.
const DefaultDataTimeout = 3 * time.Second

// ErrDataTimeout ends a transfer that moved no data for RunConfig.DataTimeout: a download that
// received nothing, or an upload whose body the connection did not take (socket buffer full and
// not draining). Both sides send without pause, so silence means a dead connection, e.g. the
// Target's reset (TCP RST, never retransmitted) was lost, or the path drops everything, and the
// Client would otherwise wait for its deadline.
var ErrDataTimeout = errors.New("no data received within the data timeout")

// DefaultPingInterval is the gap between ping starts the API uses when none is requested.
// RunConfig itself takes 0 literally (back-to-back), so callers resolve "unset" before.
const DefaultPingInterval = 100 * time.Millisecond

// RunConfig describes one measurement run.
type RunConfig struct {
	BaseURL      string        // e.g. https://target:8443
	Duration     time.Duration // measured transfer time (after warm-up)
	Warmup       time.Duration // transferred but not measured, 0 = no warm-up
	Streams      int           // 0 or 1; more is an extension point, not supported yet
	Pings        int           // latency samples, 0 = DefaultPings
	PingInterval time.Duration // gap between ping starts; 0 = back-to-back (the Target may refuse it)
	Grace        time.Duration // extra time per subtest over its plan, 0 = DefaultGrace
	DataTimeout  time.Duration // no data moved this long ends a transfer, 0 = DefaultDataTimeout
}

// Validate checks the request. Warmup + Duration is only sanity-capped by MaxDuration (1h):
// the Target refuses a transfer longer than its own limit (400).
//
//nolint:gocyclo // validation is one flat list of independent checks; splitting it hides nothing
func (c RunConfig) Validate() error {
	switch {
	case c.BaseURL == "":
		return errors.New("base url is required")
	case c.Duration <= 0:
		return errors.New("duration must be positive")
	case c.Warmup < 0:
		return errors.New("warmup must not be negative")
	case c.Duration > MaxDuration || c.Warmup > MaxDuration-c.Duration: // no sum: it could overflow
		return fmt.Errorf("warmup + duration must be <= %v", MaxDuration)
	case c.Streams < 0 || c.Streams > 1:
		return errors.New("only 1 stream is supported")
	case c.Pings < 0:
		return errors.New("pings must not be negative")
	case c.PingInterval < 0:
		return errors.New("ping interval must not be negative")
	case c.Grace < 0 || c.DataTimeout < 0:
		return errors.New("grace and data timeout must not be negative")
	}
	return nil
}

func (c RunConfig) dataTimeout() time.Duration {
	if c.DataTimeout == 0 {
		return DefaultDataTimeout
	}
	return c.DataTimeout
}

// DefaultGrace is the extra time a subtest gets over its plan: connection setup, the last
// write, the response, and on a slow link the data still in the socket buffers (about
// 1-2 MB, so 10s holds down to ~3 Mbit/s, see docs/evaluation.md).
const DefaultGrace = 10 * time.Second

func (c RunConfig) grace() time.Duration {
	if c.Grace == 0 {
		return DefaultGrace
	}
	return c.Grace
}

func (c RunConfig) pings() int {
	if c.Pings == 0 {
		return DefaultPings
	}
	return c.Pings
}

// pingFloor is the least time one ping is planned with, whatever the interval: back-to-back
// pings still take a round trip each.
const pingFloor = 20 * time.Millisecond

// LatencyPlan is the planned latency phase: pings x the interval, at least pingFloor per ping.
func (c RunConfig) LatencyPlan() time.Duration {
	return time.Duration(c.pings()) * max(c.PingInterval, pingFloor)
}

// Throughput is the raw result of download/upload, measured by the receiver.
type Throughput struct {
	Bytes         int64         // after warm-up
	Elapsed       time.Duration // after warm-up, receiver monotonic clock
	WarmupBytes   int64         // received during warm-up
	WarmupElapsed time.Duration // warm-up duration, from the first body byte (both directions)
	// SentBytes is counted by the sender over the whole transfer (warm-up included):
	// download = Target (HTTP trailer X-Sent-Bytes), upload = Client.
	// HasSentBytes is false when the count was lost (e.g. a broken download has no trailer).
	SentBytes    int64
	HasSentBytes bool
}

// Bps returns bits per second after warm-up (0 when nothing was measured).
func (t Throughput) Bps() float64 {
	if t.Elapsed <= 0 {
		return 0
	}
	return float64(t.Bytes) * 8 / t.Elapsed.Seconds()
}

// SentBytesHeader is the HTTP trailer with the bytes written by the Target on /download.
const SentBytesHeader = "X-Sent-Bytes"

// Download calls GET /download?duration=Warmup+Duration and measures received bytes (receiver side).
// The clock starts at the first body byte, as on the Target for upload: connection setup,
// request RTT and the Target's time to first byte are never measured (also with warmup 0),
// slow start falls into warm-up.
// On error the partial Throughput received so far is returned with it.
func Download(ctx context.Context, client *http.Client, cfg RunConfig) (Throughput, Meta, error) {
	rec := newMetaRecorder()
	if err := cfg.Validate(); err != nil {
		return Throughput{}, rec.finish(), stageErr(KindDownload, StageConfig, "", err)
	}
	// The data timeout cancels the request: that also closes the connection (with RST).
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	u := cfg.BaseURL + "/download?duration=" + url.QueryEscape((cfg.Warmup + cfg.Duration).String())
	req, err := http.NewRequestWithContext(rec.trace(ctx), http.MethodGet, u, nil)
	if err != nil {
		return Throughput{}, rec.finish(), stageErr(KindDownload, StageConfig, "", err)
	}

	m := newMeter(cfg.Warmup)
	resp, err := client.Do(req)
	if err != nil {
		return Throughput{}, rec.finish(), stageErr(KindDownload, rec.connStage(), "", err)
	}
	defer resp.Body.Close()
	rec.response(resp)
	if resp.StatusCode != http.StatusOK {
		return Throughput{}, rec.finish(), statusErr(KindDownload, resp.StatusCode, resp.Status)
	}

	// Armed only for the body: connection setup is bounded by the caller's deadline.
	idle := cfg.dataTimeout()
	wd := newWatchdog(idle, func() { cancel(ErrDataTimeout) })
	defer wd.stop()
	wd.kick()
	if err := readDownloadBody(ctx, resp.Body, m, wd, idle); err != nil {
		stage := StageMeasure
		// the meter starts at the first body byte: before it, warm-up only if there is one
		if cfg.Warmup > 0 && !m.measuring() {
			stage = StageWarmup
		}
		return m.result(), rec.finish(), stageErr(KindDownload, stage, formatBytes(m.bytes)+" received", err)
	}
	meta := rec.finish()
	res := m.result()
	// trailer is available only after the body was read to EOF
	if n, ok := trailerSentBytes(resp); ok {
		res.SentBytes, res.HasSentBytes = n, true
	}
	if res.Bytes == 0 {
		return res, meta, stageErr(KindDownload, StageMeasure, "", errors.New("no data after warm-up"))
	}
	return res, meta, nil
}

// readDownloadBody reads the body to EOF, feeding every chunk to the meter and the watchdog.
// A read error caused by the data timeout names the timeout.
func readDownloadBody(ctx context.Context, body io.Reader, m *meter, wd *watchdog, idle time.Duration) error {
	buf := make([]byte, 64*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			wd.kick()
			if now := time.Now(); !m.started() {
				m.beginWithFirst(n, now)
			} else {
				m.add(n, now)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return withDataTimeout(ctx, idle, err)
		}
	}
}

// withDataTimeout names the data timeout in err when the context was canceled by it.
func withDataTimeout(ctx context.Context, idle time.Duration, err error) error {
	if cause := context.Cause(ctx); errors.Is(cause, ErrDataTimeout) {
		return fmt.Errorf("%w (%v)", cause, idle)
	}
	return err
}

// uploadStage tells where a failed upload stopped: during the warm-up, the measured part, or
// before the body was written at all (connection stage).
func uploadStage(rec *metaRecorder, body *timedReader, warmup time.Duration) (Stage, string) {
	if n := body.sentBytes(); n > 0 {
		// the body was being written (so it has a start): by the Client's clock, warm-up or measured part
		if time.Since(*body.start.Load()) < warmup {
			return StageWarmup, formatBytes(n) + " sent"
		}
		return StageMeasure, formatBytes(n) + " sent"
	}
	return rec.connStage(), ""
}

// trailerSentBytes returns the sent-bytes trailer of a finished response, if it is valid.
func trailerSentBytes(resp *http.Response) (int64, bool) {
	v := resp.Trailer.Get(SentBytesHeader)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// uploadResult is the Target response to POST /upload.
type uploadResult struct {
	Bytes       int64 `json:"bytes"`
	ElapsedNs   int64 `json:"elapsed_ns"`
	WarmupBytes int64 `json:"warmup_bytes"`
	WarmupNs    int64 `json:"warmup_ns"`
}

// Upload streams repeated payload to POST /upload?warmup=... for Warmup+Duration.
// The result is what the Target (receiver) measured: the sender's count is inflated by
// data still sitting in socket buffers. The Client's own count is returned as SentBytes.
//
// The data timeout watches the body: when the connection takes no more of it for
// DataTimeout (socket buffer full, nothing acknowledged), the upload fails. It is disarmed
// once the body is sent: the result then waits for the Target to read what is still
// buffered, which on a slow link can take longer than the timeout; the per-transfer
// deadline bounds that wait.
func Upload(ctx context.Context, client *http.Client, cfg RunConfig, payload []byte) (Throughput, Meta, error) {
	rec := newMetaRecorder()
	if err := cfg.Validate(); err != nil {
		return Throughput{}, rec.finish(), stageErr(KindUpload, StageConfig, "", err)
	}
	if len(payload) == 0 {
		return Throughput{}, rec.finish(), stageErr(KindUpload, StageConfig, "", errors.New("payload is empty"))
	}
	// The data timeout cancels the request: that also closes the connection (with RST).
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := cfg.dataTimeout()
	wd := newWatchdog(idle, func() { cancel(ErrDataTimeout) })
	defer wd.stop()
	body := &timedReader{payload: payload, length: cfg.Warmup + cfg.Duration, wd: wd}
	sent := func() Throughput { return Throughput{SentBytes: body.sentBytes(), HasSentBytes: true} }
	u := cfg.BaseURL + "/upload?warmup=" + url.QueryEscape(cfg.Warmup.String())
	req, err := http.NewRequestWithContext(rec.trace(ctx), http.MethodPost, u, body)
	if err != nil {
		return Throughput{}, rec.finish(), stageErr(KindUpload, StageConfig, "", err)
	}
	req.ContentLength = -1 // unknown length, chunked
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := client.Do(req)
	if err != nil {
		stage, detail := uploadStage(rec, body, cfg.Warmup)
		return sent(), rec.finish(), stageErr(KindUpload, stage, detail, withDataTimeout(ctx, idle, err))
	}
	wd.stop() // the Target answered: it ended the upload, possibly before the body did
	defer resp.Body.Close()
	rec.response(resp)
	if resp.StatusCode != http.StatusOK {
		return sent(), rec.finish(), statusErr(KindUpload, resp.StatusCode, resp.Status)
	}
	var r uploadResult
	err = json.NewDecoder(resp.Body).Decode(&r)
	meta := rec.finish()
	if err != nil {
		return sent(), meta, stageErr(KindUpload, StageResponse, "", fmt.Errorf("bad result: %w", err))
	}
	res := Throughput{
		Bytes: r.Bytes, Elapsed: time.Duration(r.ElapsedNs),
		WarmupBytes: r.WarmupBytes, WarmupElapsed: time.Duration(r.WarmupNs),
		SentBytes: body.sentBytes(), HasSentBytes: true,
	}
	if r.Bytes <= 0 || r.ElapsedNs <= 0 {
		return res, meta, stageErr(KindUpload, StageMeasure, "", errors.New("no data after warm-up"))
	}
	return res, meta, nil
}

// timedReader repeats payload for length from its first Read (the first body byte, as on the
// Target: connection setup does not shorten it), then returns io.EOF (clean end of body).
// The transport reads the body on its own goroutine, so the start and the counter are atomic.
// Every read kicks the watchdog (if any): the transport asks for more only once the
// connection took the previous chunk. At the end the watchdog is stopped.
type timedReader struct {
	payload []byte
	off     int
	length  time.Duration
	start   atomic.Pointer[time.Time] // set by the first Read, before anything is counted in sent
	sent    atomic.Int64
	wd      *watchdog
}

func (r *timedReader) Read(p []byte) (int, error) {
	now := time.Now()
	if r.start.Load() == nil {
		first := now // escapes to the heap: allocated on the first Read only
		r.start.CompareAndSwap(nil, &first)
	}
	if now.Sub(*r.start.Load()) >= r.length {
		if r.wd != nil {
			r.wd.stop()
		}
		return 0, io.EOF
	}
	if r.wd != nil {
		r.wd.kick()
	}
	n := copy(p, r.payload[r.off:])
	r.off = (r.off + n) % len(r.payload)
	r.sent.Add(int64(n))
	return n, nil
}

func (r *timedReader) sentBytes() int64 { return r.sent.Load() }
