package measurement

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
)

// Kind of test that can be requested in one run.
type Kind string

const (
	KindLatency  Kind = "latency"
	KindDownload Kind = "download"
	KindUpload   Kind = "upload"
)

// AllKinds in execution order.
var AllKinds = []Kind{KindLatency, KindDownload, KindUpload}

// ValidateKinds checks requested tests: known kinds, no duplicates. Empty = all.
func ValidateKinds(tests []Kind) error {
	for i, t := range tests {
		if !slices.Contains(AllKinds, t) {
			return fmt.Errorf("unknown test %q", t)
		}
		if slices.Contains(tests[:i], t) {
			return fmt.Errorf("duplicate test %q", t)
		}
	}
	return nil
}

// SubResult is the outcome of one subtest. Meta is filled also on error, and a failed
// download/upload may carry the partial Throughput received before the error.
type SubResult struct {
	Kind       Kind
	Meta       Meta
	Throughput Throughput   // download, upload
	Latency    LatencyStats // latency
	Err        error
}

// Result of Run: one SubResult per executed subtest, in execution order.
type Result struct {
	Tests []SubResult
}

// Get returns the result of one kind, ok=false if it was not run.
func (r Result) Get(k Kind) (SubResult, bool) {
	for _, s := range r.Tests {
		if s.Kind == k {
			return s, true
		}
	}
	return SubResult{}, false
}

// Phase of a subtest event.
type Phase int

const (
	Started Phase = iota
	Finished
)

func (p Phase) String() string {
	if p == Started {
		return "started"
	}
	return "finished"
}

// Event reports subtest progress to the caller (e.g. the DB writer).
type Event struct {
	Kind   Kind
	Phase  Phase
	At     time.Time  // wall clock when the event was created
	Result *SubResult // only for Finished

	ack chan error // Started before traffic: Run waits until the consumer calls Ack or Reject
}

// ErrNotRecorded ends Run when the consumer rejected a Started event: traffic that cannot
// be recorded is not generated.
var ErrNotRecorded = errors.New("subtest start not recorded")

// Ack tells Run that the consumer stored the event. The consumer must call Ack or Reject
// exactly once for every event; both are no-ops for events Run does not wait on.
func (e Event) Ack() { e.Reject(nil) }

// Reject tells Run that the event could not be stored (err != nil): Run then starts no more
// subtests and returns ErrNotRecorded. Reject(nil) is Ack.
func (e Event) Reject(err error) {
	if e.ack != nil {
		e.ack <- err
	}
}

// Run executes requested tests (empty = all) in fixed order latency, download, upload.
// A failed test does not stop the others; the caller decides run status from the results.
//
// The whole run holds one Target session: it is opened before the first subtest (waiting up
// to LeaseWait while the Target is busy) and closed after the last one, when every byte has
// been received. If no session can be opened, every requested subtest fails with stage lease, or with
// dns/connect/tls/request when the Target did not answer at all.
// Each subtest has its own deadline (latency: the Target's max latency, transfers: warmup +
// duration; both plus grace minus a margin), so the client gives up before the Target revokes.
//
// events (may be nil) receives Started right before a subtest's first request and Finished
// with its result after it. The send blocks, and before the first request of a subtest Run
// also waits until the consumer has acknowledged Started (Event.Ack, i.e. it is stored), or
// ctx is done: no traffic runs ahead of what is recorded (DB down = no next subtest). The
// consumer must keep reading and acknowledging until Run returns. Sends happen outside the measured interval. A long stall still
// counts against the session's max lifetime: the Target may then end the session and the
// remaining subtests fail with stage lease.
//
// When ctx is canceled no further subtest is started and ctx.Err() is returned with the
// results so far; likewise ErrNotRecorded when the consumer rejected a Started event.
// Other errors are only for an invalid request (nothing was run).
func Run(ctx context.Context, client *http.Client, cfg RunConfig, payload []byte, tests []Kind, events chan<- Event) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	if err := ValidateKinds(tests); err != nil {
		return Result{}, err
	}
	plan := planOf(tests)
	var res Result
	g, err := openSession(ctx, client, cfg, plan)
	if err != nil {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		// recorded like any failed subtest, so the run ends 'failed' with the reason
		return failAll(events, plan, err), nil
	}
	aborted := false // a failed subtest may leave data in flight: the Target then drains
	defer func() { closeSession(client, cfg.BaseURL, g.token, aborted) }()
	sctx := withSession(ctx, g.token)

	for _, k := range plan {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := startSubtest(ctx, events, k); err != nil {
			return res, err
		}
		sub := runSubtest(sctx, client, cfg, g, payload, k)
		aborted = aborted || sub.Err != nil
		res.Tests = append(res.Tests, sub)
		emit(events, Event{Kind: k, Phase: Finished, At: time.Now(), Result: &sub})
	}
	// canceled during the last subtest: report it like a cancel before the next one
	return res, ctx.Err()
}

// planOf returns the requested tests in fixed execution order, independent of the request order;
// no tests means all of them.
func planOf(tests []Kind) []Kind {
	var plan []Kind
	for _, k := range AllKinds {
		if len(tests) == 0 || slices.Contains(tests, k) {
			plan = append(plan, k)
		}
	}
	return plan
}

// emit sends e to events; with nil events nothing is recorded.
func emit(events chan<- Event, e Event) {
	if events != nil {
		events <- e
	}
}

// startSubtest sends Started for k and waits until the consumer has acknowledged it (stored).
// Without events (nil) nothing is recorded and nothing is waited for.
func startSubtest(ctx context.Context, events chan<- Event, k Kind) error {
	if events == nil {
		return nil
	}
	ack := make(chan error, 1)
	events <- Event{Kind: k, Phase: Started, At: time.Now(), ack: ack}
	select {
	case err := <-ack:
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrNotRecorded, k, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// failAll records every subtest of plan as failed: no session could be opened. The stage is
// lease, or the connection stage when the Target did not answer.
func failAll(events chan<- Event, plan []Kind, cause error) Result {
	var res Result
	for _, k := range plan {
		now := time.Now()
		emit(events, Event{Kind: k, Phase: Started, At: now})
		var err error = &StageError{Kind: k, Stage: StageLease, Err: cause}
		if oe, ok := errors.AsType[*openNetError](cause); ok {
			// no response: the Target is unreachable or the handshake failed, not busy
			err = stageErr(k, oe.stage, "", oe.err)
		}
		sub := SubResult{Kind: k, Meta: Meta{StartedAt: now, FinishedAt: now}, Err: err}
		res.Tests = append(res.Tests, sub)
		emit(events, Event{Kind: k, Phase: Finished, At: time.Now(), Result: &sub})
	}
	return res
}

// runSubtest runs one subtest inside the session and returns its result.
func runSubtest(sctx context.Context, client *http.Client, cfg RunConfig, g grant, payload []byte, k Kind) SubResult {
	sub := SubResult{Kind: k}
	switch k {
	case KindLatency:
		lctx, cancel := context.WithTimeout(sctx, clientDeadline(g.maxLatency, g.grace))
		sub.Latency, sub.Meta, sub.Err = latency(lctx, client, cfg.BaseURL, cfg.pings(), cfg.PingInterval)
		cancel()
	case KindDownload:
		tctx, cancel := context.WithTimeout(sctx, transferDeadline(cfg, g.grace))
		sub.Throughput, sub.Meta, sub.Err = Download(tctx, client, cfg)
		cancel()
	case KindUpload:
		tctx, cancel := context.WithTimeout(sctx, transferDeadline(cfg, g.grace))
		sub.Throughput, sub.Meta, sub.Err = Upload(tctx, client, cfg, payload)
		cancel()
	}
	return sub
}

// transferDeadline is the client's limit for one download/upload: shorter than the Target's
// (warmup + duration + grace), so a live client aborts first and cleanly.
func transferDeadline(cfg RunConfig, grace time.Duration) time.Duration {
	return clientDeadline(cfg.Warmup+cfg.Duration, grace)
}

// clientDeadline is a planned time plus the Target's grace minus a margin: the client gives up
// before the Target's own limit (planned + grace), so it aborts first and cleanly.
func clientDeadline(planned, grace time.Duration) time.Duration {
	return planned + grace - min(time.Second, grace/2)
}
