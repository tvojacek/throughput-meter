//go:build integration

// Integration tests against a migrated database (db/init.sql), as the throughput_client login.
// Run with test/db.sh, which starts a throwaway PostgreSQL and sets TEST_DATABASE_URL.
package store

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/measurement"
)

func openTest(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set (use test/db.sh)")
	}
	s, err := Open(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// unique client name per test: tests share the database and the sweep is per client
func clientName(t *testing.T) string {
	return "it-" + time.Now().Format("150405.000000000")
}

func newRun(t *testing.T, s *Store, client string, tests ...measurement.Kind) int64 {
	t.Helper()
	id, err := s.CreateRun(context.Background(), NewRun{
		ClientName: client, TargetName: "target", TargetURI: "https://target:8443", Tests: tests,
		Duration: time.Second, Warmup: 100 * time.Millisecond, Streams: 1, Pings: 3,
		PingInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, err := s.StartRun(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("start run: %v %v", ok, err)
	}
	return id
}

func meta() measurement.Meta {
	now := time.Now()
	return measurement.Meta{
		StartedAt: now.Add(-time.Second), FinishedAt: now,
		PeerAddr: netip.MustParseAddr("10.0.0.2"), LocalAddr: netip.MustParseAddr("10.0.0.1"),
		CertSHA256: make([]byte, 32),
	}
}

func started(k measurement.Kind) measurement.Event {
	return measurement.Event{Kind: k, Phase: measurement.Started, At: time.Now()}
}

func finished(r measurement.SubResult) measurement.Event {
	return measurement.Event{Kind: r.Kind, Phase: measurement.Finished, At: time.Now(), Result: &r}
}

func okThroughput(k measurement.Kind) measurement.SubResult {
	return measurement.SubResult{Kind: k, Meta: meta(), Throughput: measurement.Throughput{
		Bytes: 125_000_000, Elapsed: time.Second, WarmupBytes: 1000, WarmupElapsed: 100 * time.Millisecond,
		SentBytes: 125_001_000, HasSentBytes: true,
	}}
}

func okLatency() measurement.SubResult {
	l := measurement.NewLatencyStats([]time.Duration{time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond})
	l.NewConn = []int{1} // stored as given; the stats are not recomputed
	return measurement.SubResult{Kind: measurement.KindLatency, Meta: meta(), Latency: l}
}

func write(t *testing.T, s *Store, id int64, evs ...measurement.Event) {
	t.Helper()
	for _, ev := range evs {
		if err := s.WriteEvent(context.Background(), id, ev); err != nil {
			t.Fatalf("%s %s: %v", ev.Kind, ev.Phase, err)
		}
	}
}

func TestRunLifecycle(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	id := newRun(t, s, clientName(t), measurement.KindLatency, measurement.KindDownload, measurement.KindUpload)

	write(t, s, id,
		started(measurement.KindLatency), finished(okLatency()),
		started(measurement.KindDownload), finished(okThroughput(measurement.KindDownload)),
		started(measurement.KindUpload))
	r, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "running" {
		t.Fatalf("status %q before last subtest, want running", r.Status)
	}
	if r.PingIntervalNs != int64(50*time.Millisecond) {
		t.Fatalf("ping_interval_ns %d, want 50ms", r.PingIntervalNs)
	}

	// upload fails with partial bytes -> run partial
	up := measurement.SubResult{Kind: measurement.KindUpload, Meta: meta(), Err: errors.New("upload: status 429"),
		Throughput: measurement.Throughput{SentBytes: 10, HasSentBytes: true}}
	write(t, s, id, finished(up))
	// a retried event after a lost commit changes nothing
	write(t, s, id, finished(okThroughput(measurement.KindUpload)))

	r, err = s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "partial" || r.FinishedAt == nil {
		t.Fatalf("run %q finished %v, want partial", r.Status, r.FinishedAt)
	}
	if r.Latency == nil || r.Latency.Status != "succeeded" || *r.Latency.MedianMs != 2 || *r.Latency.Samples != 3 ||
		r.Latency.NewConnSamples == nil || *r.Latency.NewConnSamples != 1 {
		t.Fatalf("latency %+v", r.Latency)
	}
	if len(r.Throughput) != 2 {
		t.Fatalf("throughput rows %d", len(r.Throughput))
	}
	for _, th := range r.Throughput {
		switch th.Direction {
		case "download":
			if th.Status != "succeeded" || *th.SustainedMbps != 1000 || *th.PeerIP != "10.0.0.2" || th.CertSHA256 == nil {
				t.Fatalf("download %+v", th)
			}
		case "upload":
			if th.Status != "failed" || *th.Error != "upload: status 429" || th.SustainedMbps != nil || *th.SentBytes != 10 {
				t.Fatalf("upload %+v", th)
			}
		}
	}
}

func TestAllFailedAndSucceeded(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	c := clientName(t)

	failed := newRun(t, s, c, measurement.KindDownload)
	write(t, s, failed, started(measurement.KindDownload),
		finished(measurement.SubResult{Kind: measurement.KindDownload, Meta: measurement.Meta{StartedAt: time.Now(), FinishedAt: time.Now()},
			Err: errors.New("dial tcp: connection refused")}))
	ok := newRun(t, s, c, measurement.KindUpload)
	write(t, s, ok, started(measurement.KindUpload), finished(okThroughput(measurement.KindUpload)))

	for id, want := range map[int64]string{failed: "failed", ok: "succeeded"} {
		r, err := s.GetRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != want {
			t.Fatalf("run %d status %q, want %q", id, r.Status, want)
		}
	}
}

// Sweep marks own queued/running runs and running subtests interrupted, not others'.
func TestSweep(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	c := clientName(t)

	running := newRun(t, s, c, measurement.KindDownload)
	write(t, s, running, started(measurement.KindDownload))
	queued, err := s.CreateRun(ctx, NewRun{ClientName: c, TargetName: "target", TargetURI: "https://target:8443",
		Tests: []measurement.Kind{measurement.KindLatency}, Duration: time.Second, Streams: 1, Pings: 1})
	if err != nil {
		t.Fatal(err)
	}
	other := newRun(t, s, c+"-other", measurement.KindDownload)

	n, err := s.Sweep(ctx, c, "client restarted")
	if err != nil || n != 2 {
		t.Fatalf("sweep: %d %v, want 2", n, err)
	}
	for _, id := range []int64{running, queued} {
		r, err := s.GetRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != "interrupted" || *r.Error != "client restarted" {
			t.Fatalf("run %d: %q %v", id, r.Status, r.Error)
		}
	}
	r, _ := s.GetRun(ctx, running)
	if len(r.Throughput) != 1 || r.Throughput[0].Status != "interrupted" {
		t.Fatalf("subtest not interrupted: %+v", r.Throughput)
	}
	if r, _ := s.GetRun(ctx, other); r.Status != "running" {
		t.Fatalf("other client's run swept: %q", r.Status)
	}
	// a swept run is not started again
	if ok, err := s.StartRun(ctx, queued); err != nil || ok {
		t.Fatalf("start swept run: %v %v", ok, err)
	}
}

// StartRun is idempotent: a retry after a lost acknowledgment succeeds and keeps started_at.
func TestStartRunRetry(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	id := newRun(t, s, clientName(t), measurement.KindDownload) // already started once
	first, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if ok, err := s.StartRun(ctx, id); err != nil || !ok {
		t.Fatalf("retry: %v %v", ok, err)
	}
	again, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != "running" || first.StartedAt == nil || again.StartedAt == nil || !again.StartedAt.Equal(*first.StartedAt) {
		t.Fatalf("after retry: status %q started_at %v, want running and %v", again.Status, again.StartedAt, first.StartedAt)
	}
}

// A cancelled subtest (shutdown) is 'interrupted' and does not finish the run.
func TestCancelledSubtest(t *testing.T) {
	s := openTest(t)
	id := newRun(t, s, clientName(t), measurement.KindDownload)
	write(t, s, id, started(measurement.KindDownload),
		finished(measurement.SubResult{Kind: measurement.KindDownload, Meta: meta(), Err: context.Canceled}))
	r, err := s.GetRun(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "running" || r.Throughput[0].Status != "interrupted" {
		t.Fatalf("run %q subtest %q", r.Status, r.Throughput[0].Status)
	}
}

// Writer against the real DB: events of a whole run are written in order.
func TestWriterRealDB(t *testing.T) {
	s := openTest(t)
	id := newRun(t, s, clientName(t), measurement.KindLatency)
	events := make(chan measurement.Event)
	done := make(chan int)
	w := &Writer{Store: s}
	go func() { done <- w.Consume(context.Background(), id, events) }()
	events <- started(measurement.KindLatency)
	events <- finished(okLatency())
	close(events)
	if n := <-done; n != 0 {
		t.Fatalf("%d unwritten", n)
	}
	r, _ := s.GetRun(context.Background(), id)
	if r.Status != "succeeded" {
		t.Fatalf("status %q", r.Status)
	}
}

func TestAnalytics(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	c := clientName(t)
	since := time.Now().Add(-time.Minute)
	target := "t" + time.Now().Format("150405.000000000")

	// own target name so other tests do not change the numbers
	mk := func(mbps int64, fail bool) {
		id, err := s.CreateRun(ctx, NewRun{ClientName: c, TargetName: target, TargetURI: "https://x:1",
			Tests: []measurement.Kind{measurement.KindDownload}, Duration: time.Second, Streams: 1, Pings: 1})
		if err != nil {
			t.Fatal(err)
		}
		s.StartRun(ctx, id)
		r := okThroughput(measurement.KindDownload)
		r.Throughput.Bytes = mbps * 125_000 // 1 s
		if fail {
			r.Err = errors.New("boom")
		}
		write(t, s, id, started(measurement.KindDownload), finished(r))
	}
	mk(100, false)
	mk(200, false)
	mk(300, false)
	mk(0, true)

	a, err := s.Analytics(ctx, AnalyticsQuery{Since: since, Target: target, Bucket: time.Hour, Top: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Throughput) != 1 {
		t.Fatalf("throughput stats %+v", a.Throughput)
	}
	ts := a.Throughput[0]
	if ts.Subtests != 4 || ts.Succeeded != 3 || ts.FailRate != 0.25 || *ts.AvgMbps != 200 || *ts.MedianMbps != 200 || *ts.MaxMbps != 300 {
		t.Fatalf("stats %+v", ts)
	}
	if *ts.P95Mbps < 280 || *ts.P95Mbps > 300 {
		t.Fatalf("p95 %v", *ts.P95Mbps)
	}
	if len(a.Runs) != 1 || a.Runs[0].Runs != 4 || a.Runs[0].Failed != 1 || *a.Runs[0].FailRate != 0.25 {
		t.Fatalf("runs %+v", a.Runs)
	}
	if len(a.Trend) != 1 || a.Trend[0].Succeeded != 3 {
		t.Fatalf("trend %+v", a.Trend)
	}
	if len(a.Extremes) != 2 || a.Extremes[0].Rank != "best" || a.Extremes[0].Mbps != 300 ||
		a.Extremes[1].Rank != "worst" || a.Extremes[1].Mbps != 100 {
		t.Fatalf("best/worst %+v", a.Extremes)
	}

	// top >= runs: both lists are complete, every run is in both
	a, err = s.Analytics(ctx, AnalyticsQuery{Since: since, Target: target, Bucket: time.Hour, Top: 3})
	if err != nil {
		t.Fatal(err)
	}
	var best, worst []float64
	for _, e := range a.Extremes {
		if e.Rank == "best" {
			best = append(best, e.Mbps)
		} else {
			worst = append(worst, e.Mbps)
		}
	}
	if !slices.Equal(best, []float64{300, 200, 100}) || !slices.Equal(worst, []float64{300, 200, 100}) {
		t.Fatalf("top 3: best %v worst %v", best, worst)
	}
}

// Failed subtests keep partial data (diagnostics) but never enter the summary:
// with zero succeeded subtests the averages are null, for latency and for throughput.
func TestAnalyticsIgnoresFailedData(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	c := clientName(t)
	since := time.Now().Add(-time.Minute)
	target := "f" + time.Now().Format("150405.000000000")

	id, err := s.CreateRun(ctx, NewRun{ClientName: c, TargetName: target, TargetURI: "https://x:1",
		Tests:    []measurement.Kind{measurement.KindLatency, measurement.KindDownload},
		Duration: time.Second, Streams: 1, Pings: 3})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.StartRun(ctx, id); err != nil || !ok {
		t.Fatalf("start: %v %v", ok, err)
	}
	lat := okLatency() // samples measured before the error
	lat.Err = errors.New("ping: boom")
	dl := okThroughput(measurement.KindDownload) // bytes received before the error
	dl.Err = errors.New("download: boom")
	write(t, s, id, started(measurement.KindLatency), finished(lat),
		started(measurement.KindDownload), finished(dl))

	a, err := s.Analytics(ctx, AnalyticsQuery{Since: since, Target: target, Bucket: time.Hour, Top: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Latency) != 1 {
		t.Fatalf("latency stats %+v", a.Latency)
	}
	l := a.Latency[0]
	if l.Subtests != 1 || l.Succeeded != 0 || l.AvgMedianMs != nil || l.MedianMedianMs != nil || l.P95MedianMs != nil || l.AvgJitterMs != nil {
		t.Fatalf("failed latency in summary: %+v", l)
	}
	if len(a.Throughput) != 1 {
		t.Fatalf("throughput stats %+v", a.Throughput)
	}
	ts := a.Throughput[0]
	if ts.Subtests != 1 || ts.Succeeded != 0 || ts.AvgMbps != nil || ts.MedianMbps != nil || ts.MaxMbps != nil {
		t.Fatalf("failed throughput in summary: %+v", ts)
	}
	if len(a.Trend) != 0 || len(a.Extremes) != 0 {
		t.Fatalf("failed data in trend/best_worst: %+v %+v", a.Trend, a.Extremes)
	}
	// the partial samples are still stored for diagnostics
	run, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "failed" {
		t.Fatalf("run status %q, want failed", run.Status)
	}
}

// InterruptRun closes one unfinished run and its running subtests; a finished run stays.
func TestInterruptRun(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	c := clientName(t)
	id := newRun(t, s, c, measurement.KindLatency, measurement.KindDownload)
	write(t, s, id, started(measurement.KindLatency), finished(okLatency()), started(measurement.KindDownload))
	if changed, err := s.InterruptRun(ctx, id, "1 result events not written to the database"); err != nil || !changed {
		t.Fatalf("changed %v, err %v", changed, err)
	}
	r, err := s.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "interrupted" || r.Error == nil || *r.Error == "" {
		t.Fatalf("run %q error %v, want interrupted with reason", r.Status, r.Error)
	}
	if r.Latency == nil || r.Latency.Status != "succeeded" || len(r.Throughput) != 1 || r.Throughput[0].Status != "interrupted" {
		t.Fatalf("subtests: latency %+v throughput %+v", r.Latency, r.Throughput)
	}

	done := newRun(t, s, c, measurement.KindLatency)
	write(t, s, done, started(measurement.KindLatency), finished(okLatency()))
	if changed, err := s.InterruptRun(ctx, done, "late"); err != nil || changed {
		t.Fatalf("finished run: changed %v, err %v", changed, err)
	}
	if r, _ := s.GetRun(ctx, done); r.Status != "succeeded" {
		t.Fatalf("finished run changed to %q", r.Status)
	}
}
