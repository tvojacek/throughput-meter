package measurement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// DefaultLeaseWait is how long Run waits for a busy Target when RunConfig.LeaseWait is 0.
const DefaultLeaseWait = 2 * time.Minute

// sessionCloseTimeout bounds DELETE /session; it does not follow the run context, so a
// canceled run still frees the Target.
const sessionCloseTimeout = 5 * time.Second

// grant is a parsed SessionGrant.
type grant struct {
	token      string
	grace      time.Duration
	maxLatency time.Duration
}

// sessionRequest is the plan of a run for POST /session (tests in execution order).
func sessionRequest(cfg RunConfig, tests []Kind) SessionRequest {
	req := SessionRequest{Tests: tests}
	for _, k := range tests {
		switch k {
		case KindLatency:
			req.Pings, req.PingInterval = cfg.pings(), cfg.PingInterval.String()
		default:
			req.Warmup, req.Duration = cfg.Warmup.String(), cfg.Duration.String()
		}
	}
	if cfg.Grace > 0 {
		req.Grace = cfg.Grace.String()
	}
	return req
}

// maxOpenNetRetries bounds retries of POST /session after a transport error (timeout, dropped
// connection): the Target may have granted a session whose 201 was lost. That orphan answers
// 429 until its idle timeout and drain; the retries then wait for it like for any busy Target.
const maxOpenNetRetries = 3

// openSession opens a session, retrying while the Target is busy (429) until LeaseWait, and
// up to maxOpenNetRetries times after a transport error. Other refusals (400: plan outside
// the Target limits) fail at once.
func openSession(ctx context.Context, client *http.Client, cfg RunConfig, tests []Kind) (grant, error) {
	body, err := json.Marshal(sessionRequest(cfg, tests))
	if err != nil {
		return grant{}, err
	}
	wait := leaseWait(cfg)
	deadline := time.Now().Add(wait)
	netRetries := 0
	for {
		g, retry, err := tryOpenSession(ctx, client, cfg.BaseURL, body)
		if errors.Is(err, errOpenNet) {
			if netRetries++; netRetries > maxOpenNetRetries || ctx.Err() != nil {
				return grant{}, err
			}
			retry = time.Second
		}
		if err == nil || retry == 0 {
			return g, err
		}
		if time.Now().Add(retry).After(deadline) {
			return grant{}, waitedOut(err, wait)
		}
		if err := sleepCtx(ctx, retry); err != nil {
			return grant{}, err
		}
	}
}

// waitedOut is the error when the lease wait runs out: the last transport error (the real
// cause, not a busy Target), or "target busy".
func waitedOut(last error, wait time.Duration) error {
	if errors.Is(last, errOpenNet) {
		return last
	}
	return fmt.Errorf("target busy, waited %v", wait)
}

// leaseWait is how long a run waits for a busy Target: the configured lease wait or the default.
func leaseWait(cfg RunConfig) time.Duration {
	if cfg.LeaseWait == 0 {
		return DefaultLeaseWait
	}
	return cfg.LeaseWait
}

// errOpenNet marks a POST /session that got no response (it may still have been granted).
var errOpenNet = errors.New("no response to session open")

// openNetError is an errOpenNet with the connection stage where the request stopped
// (dns, connect, tls, request), so a run against an unreachable Target says why.
type openNetError struct {
	stage Stage
	err   error
}

func (e *openNetError) Error() string   { return errOpenNet.Error() + ": " + e.err.Error() }
func (e *openNetError) Unwrap() []error { return []error{errOpenNet, e.err} }

// tryOpenSession returns retry > 0 when the Target is busy, and an error wrapping errOpenNet
// when no response arrived.
func tryOpenSession(ctx context.Context, client *http.Client, baseURL string, body []byte) (grant, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/session", bytes.NewReader(body))
	if err != nil {
		return grant{}, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	rec := newMetaRecorder()
	req = req.WithContext(rec.trace(ctx))
	resp, err := client.Do(req)
	if err != nil {
		return grant{}, 0, &openNetError{stage: rec.connStage(), err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		return grant{}, 0, &openNetError{stage: StageRequest, err: err}
	}
	switch resp.StatusCode {
	case http.StatusCreated:
	case http.StatusTooManyRequests:
		return grant{}, retryAfter(resp.Header.Get("Retry-After")), errors.New("target busy")
	default:
		return grant{}, 0, fmt.Errorf("session refused: %s: %s", statusText(resp.StatusCode, resp.Status), strings.TrimSpace(string(data)))
	}
	g, err := parseGrant(data)
	if err != nil {
		// the Target granted a session: free it now instead of blocking everyone until its
		// idle timeout and drain
		var sg SessionGrant
		if json.Unmarshal(data, &sg) == nil && sg.Token != "" {
			closeSession(client, baseURL, sg.Token, false)
		}
	}
	return g, 0, err
}

// retryAfter is the wait a busy Target asked for (seconds, at most 5s); 1s without a valid value.
func retryAfter(header string) time.Duration {
	retry := time.Second
	if sec, err := strconv.Atoi(header); err == nil && sec > 0 {
		retry = time.Duration(min(sec, 5)) * time.Second
	}
	return retry
}

// parseGrant decodes the SessionGrant of a 201 response.
func parseGrant(data []byte) (grant, error) {
	var sg SessionGrant
	if err := json.Unmarshal(data, &sg); err != nil {
		return grant{}, fmt.Errorf("bad session grant: %w", err)
	}
	grace, err := time.ParseDuration(sg.Grace)
	if err != nil || sg.Token == "" {
		return grant{}, fmt.Errorf("bad session grant %q", data)
	}
	maxLatency, err := time.ParseDuration(sg.MaxLatency)
	if err != nil {
		return grant{}, fmt.Errorf("bad session grant %q", data)
	}
	return grant{token: sg.Token, grace: grace, maxLatency: maxLatency}, nil
}

// closeSession frees the Target. Errors are ignored: the Target's idle timeout frees it anyway.
// aborted = a subtest failed on the client: data of it may still be in flight (the Target's
// handler can end cleanly with the last bytes still in its send buffer), so the Target drains.
func closeSession(client *http.Client, baseURL, token string, aborted bool) {
	ctx, cancel := context.WithTimeout(context.Background(), sessionCloseTimeout)
	defer cancel()
	url := baseURL + "/session"
	if aborted {
		url += "?" + AbortedParam + "=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return
	}
	req.Header.Set(SessionHeader, token)
	if resp, err := client.Do(req); err == nil {
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			slog.Debug("drain body", "err", err)
		}
		if err := resp.Body.Close(); err != nil {
			slog.Debug("close body", "err", err)
		}
	}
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
