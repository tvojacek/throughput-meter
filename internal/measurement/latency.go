package measurement

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"
)

// LatencyStats are HTTP round-trip times over one keep-alive connection.
//
// A timed ping that had to open a new connection (the keep-alive one was closed by the
// Target or dropped by a NAT on the path; the transport then retries or redials) includes
// TCP and TLS handshakes: it is not a network failure, but not a plain RTT either. Such
// samples stay in Samples and are listed in NewConn; the stats leave them out, unless
// every sample is one.
type LatencyStats struct {
	Samples []time.Duration // in send order, all timed pings
	NewConn []int           // indexes into Samples of pings that opened a new connection
	Min     time.Duration
	Avg     time.Duration
	Median  time.Duration // upper median for an even count
	Max     time.Duration
	Jitter  time.Duration // mean |s[i] - s[i-1]| in send order, 0 for one sample
}

// NewLatencyStats computes stats from samples (zero value for no samples).
func NewLatencyStats(samples []time.Duration) LatencyStats {
	return newLatencyStats(samples, nil)
}

// newLatencyStats computes stats from samples without those at the newConn indexes (from all
// of them when every sample is flagged).
func newLatencyStats(all []time.Duration, newConn []int) LatencyStats {
	if len(all) == 0 {
		return LatencyStats{}
	}
	samples := make([]time.Duration, 0, len(all))
	for i, v := range all {
		if !slices.Contains(newConn, i) {
			samples = append(samples, v)
		}
	}
	if len(samples) == 0 {
		samples = all
	}
	s := LatencyStats{Samples: slices.Clone(all), NewConn: slices.Clone(newConn)}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	s.Min, s.Max, s.Median = sorted[0], sorted[len(sorted)-1], sorted[len(sorted)/2]
	var sum, diff time.Duration
	for i, v := range samples {
		sum += v
		if i > 0 {
			diff += (v - samples[i-1]).Abs()
		}
	}
	s.Avg = sum / time.Duration(len(samples))
	if len(samples) > 1 {
		s.Jitter = diff / time.Duration(len(samples)-1)
	}
	return s
}

// Latency sends one untimed GET /ping to open the connection (TCP + TLS handshake),
// then n timed requests over the same keep-alive connection, back-to-back.
// On error the stats of samples taken so far are returned with it.
func Latency(ctx context.Context, client *http.Client, baseURL string, n int) (LatencyStats, Meta, error) {
	return latency(ctx, client, baseURL, n, 0)
}

// pingOnce sends one GET /ping and drains the response, so the connection is reused.
// rec.newConn() tells afterwards whether it had to open a new connection.
func pingOnce(ctx context.Context, client *http.Client, baseURL string, rec *metaRecorder) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/ping", nil)
	if err != nil {
		return stageErr(KindLatency, StageConfig, "", err)
	}
	rec.resetConn() // the stage of a failure is where this request got, not an earlier one
	resp, err := client.Do(req)
	if err != nil {
		return stageErr(KindLatency, rec.connStage(), "", err)
	}
	defer resp.Body.Close()
	rec.response(resp)
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return stageErr(KindLatency, StageRequest, "", err)
	}
	if resp.StatusCode != http.StatusOK {
		return statusErr(KindLatency, resp.StatusCode, resp.Status)
	}
	return nil
}

// latency is Latency with a gap between ping starts: ping i starts at the previous start +
// interval, or right after the previous response when that took longer. One ping at a time.
func latency(ctx context.Context, client *http.Client, baseURL string, n int, interval time.Duration) (LatencyStats, Meta, error) {
	rec := newMetaRecorder()
	if n < 1 {
		return LatencyStats{}, rec.finish(), stageErr(KindLatency, StageConfig, "", errors.New("n must be >= 1"))
	}
	ctx = rec.trace(ctx)
	ping := func() error { return pingOnce(ctx, client, baseURL, rec) }

	next := time.Now().Add(interval)
	if err := ping(); err != nil {
		return LatencyStats{}, rec.finish(), err
	}
	samples := make([]time.Duration, 0, n)
	var newConn []int // timed pings on a new connection: flagged, left out of the stats
	for i := 0; i < n; i++ {
		if wait := time.Until(next); wait > 0 {
			if err := sleepCtx(ctx, wait); err != nil {
				return newLatencyStats(samples, newConn), rec.finish(),
					&StageError{Kind: KindLatency, Stage: StagePing, Detail: fmt.Sprintf("sample %d/%d", i+1, n), Err: err}
			}
		}
		start := time.Now()
		next = start.Add(interval)
		if err := ping(); err != nil {
			// the connection was open: a failed request is a failed timed sample
			// (a new dial after the connection dropped keeps its dns/connect/tls stage)
			if se, ok := errors.AsType[*StageError](err); ok && se.Stage == StageRequest {
				se.Stage, se.Detail = StagePing, fmt.Sprintf("sample %d/%d", i+1, n)
			}
			return newLatencyStats(samples, newConn), rec.finish(), err
		}
		samples = append(samples, time.Since(start))
		if rec.newConn() {
			newConn = append(newConn, len(samples)-1)
		}
	}
	return newLatencyStats(samples, newConn), rec.finish(), nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
