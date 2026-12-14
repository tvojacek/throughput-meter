package measurement

import (
	"context"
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
// A Target busy with another transfer answers 429: that subtest fails with stage lease.
// Each subtest has its own deadline: its plan (LatencyPlan, or warmup + duration) plus grace.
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
	var res Result
	for _, k := range planOf(tests) {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		sub := runSubtest(ctx, client, cfg, payload, k)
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

// runSubtest runs one subtest and returns its result.
func runSubtest(ctx context.Context, client *http.Client, cfg RunConfig, payload []byte, k Kind) SubResult {
	sub := SubResult{Kind: k}
	switch k {
	case KindLatency:
		lctx, cancel := context.WithTimeout(ctx, latencyDeadline(cfg))
		sub.Latency, sub.Meta, sub.Err = latency(lctx, client, cfg.BaseURL, cfg.pings(), cfg.PingInterval)
		cancel()
	case KindDownload:
		tctx, cancel := context.WithTimeout(ctx, transferDeadline(cfg))
		sub.Throughput, sub.Meta, sub.Err = Download(tctx, client, cfg)
		cancel()
	case KindUpload:
		tctx, cancel := context.WithTimeout(ctx, transferDeadline(cfg))
		sub.Throughput, sub.Meta, sub.Err = Upload(tctx, client, cfg, payload)
		cancel()
	}
	return sub
}

// latencyDeadline is the planned latency phase (LatencyPlan) plus grace.
func latencyDeadline(cfg RunConfig) time.Duration {
	return cfg.LatencyPlan() + cfg.grace()
}

// transferDeadline is warmup + duration plus grace.
func transferDeadline(cfg RunConfig) time.Duration {
	return cfg.Warmup + cfg.Duration + cfg.grace()
}
