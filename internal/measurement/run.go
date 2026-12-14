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

// Event is one step of a subtest as the Store writes it: Started, then Finished with the result.
type Event struct {
	Kind   Kind
	Phase  Phase
	At     time.Time  // wall clock when the event was created
	Result *SubResult // only for Finished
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
// When ctx is canceled no further subtest is started and ctx.Err() is returned with the
// results so far. Other errors are only for an invalid request (nothing was run).
func Run(ctx context.Context, client *http.Client, cfg RunConfig, payload []byte, tests []Kind) (Result, error) {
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
		return failAll(plan, err), nil
	}
	aborted := false // a failed subtest may leave data in flight: the Target then drains
	defer func() { closeSession(client, cfg.BaseURL, g.token, aborted) }()
	sctx := withSession(ctx, g.token)

	for _, k := range plan {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		sub := runSubtest(sctx, client, cfg, g, payload, k)
		aborted = aborted || sub.Err != nil
		res.Tests = append(res.Tests, sub)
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

// failAll records every subtest of plan as failed: no session could be opened. The stage is
// lease, or the connection stage when the Target did not answer.
func failAll(plan []Kind, cause error) Result {
	var res Result
	for _, k := range plan {
		now := time.Now()
		var err error = &StageError{Kind: k, Stage: StageLease, Err: cause}
		if oe, ok := errors.AsType[*openNetError](cause); ok {
			// no response: the Target is unreachable or the handshake failed, not busy
			err = stageErr(k, oe.stage, "", oe.err)
		}
		sub := SubResult{Kind: k, Meta: Meta{StartedAt: now, FinishedAt: now}, Err: err}
		res.Tests = append(res.Tests, sub)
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
