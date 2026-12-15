package clientsvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/store"
)

// API defaults for fields missing in POST /runs.
const (
	DefaultDuration = 5 * time.Second
	maxRequestBody  = 4 << 10
	// createRunTimeout bounds the run insert, which does not follow the request context.
	createRunTimeout = 10 * time.Second
	// maxSince bounds the /analytics window: a report over the whole history is Grafana's job.
	maxSince = 90 * 24 * time.Hour
	// Sanity bounds only: the Target checks its own limits when the run opens its session.
	maxPings     = 100_000
	maxLeaseWait = time.Hour
)

// RunRequest is the body of POST /runs. Durations use Go syntax ("5s", "500ms").
type RunRequest struct {
	Target   string             `json:"target"`
	Tests    []measurement.Kind `json:"tests,omitempty"`    // empty = all
	Duration string             `json:"duration,omitempty"` // measured part, default 5s
	Warmup   string             `json:"warmup,omitempty"`   // default 0
	Pings    int                `json:"pings,omitempty"`    // default 10
	// gap between ping starts; "" = DefaultPingInterval (100ms), "0s" = back-to-back
	// (accepted only by a Target started with -min-ping-interval 0)
	PingInterval string `json:"ping_interval,omitempty"`
	// how long the run waits for a busy Target, default 2m
	LeaseWait string `json:"lease_wait,omitempty"`
}

// RunAccepted is the 202 response of POST /runs.
type RunAccepted struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
}

// TargetInfo is one entry of GET /targets.
type TargetInfo struct {
	Name        string `json:"name"`
	URI         string `json:"uri"`
	Description string `json:"description,omitempty"`
}

// Handler returns the API mux. Authentication is mTLS on the listener (any client
// certificate of our CA with EKU ClientAuth); this layer only validates requests.
//
//	POST /runs          queue a run -> 202 {id}; 400 invalid, 409 queue full, 503 DB down
//	                    (the Target's own limits are checked when the run opens its session)
//	GET  /runs/{id}     run with subtests
//	GET  /runs?limit=N  latest runs
//	GET  /targets       allowlist
//	GET  /analytics?since=24h&target=&bucket=1h&top=3
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runs", s.postRun)
	mux.HandleFunc("GET /runs/{id}", s.getRun)
	mux.HandleFunc("GET /runs", s.listRuns)
	mux.HandleFunc("GET /targets", s.listTargets)
	mux.HandleFunc("GET /analytics", s.analytics)
	return mux
}

func (s *Service) postRun(w http.ResponseWriter, r *http.Request) {
	var req RunRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if _, err := dec.Token(); err != io.EOF {
		httpError(w, http.StatusBadRequest, "invalid json: unexpected data after JSON value")
		return
	}
	j, err := s.newJob(req)
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}

	select {
	case s.slots <- struct{}{}:
	default:
		httpError(w, http.StatusConflict, "queue full, try later")
		return
	}
	// Stored before it is queued: every accepted run is in the DB, none is measured unrecorded.
	// Not bound to the request: a caller that disconnects after the insert committed must not
	// leave a 'queued' row that is never queued.
	s.creating.RLock()
	defer s.creating.RUnlock()
	if s.createsStopped {
		<-s.slots
		httpError(w, http.StatusServiceUnavailable, "shutting down")
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), createRunTimeout)
	defer cancel()
	id, err := s.opt.Store.CreateRun(ctx, store.NewRun{
		ClientName: s.opt.Name, TargetName: j.target.Name, TargetURI: j.target.URI, Tests: j.tests,
		Duration: j.cfg.Duration, Warmup: j.cfg.Warmup, Streams: 1, Pings: j.cfg.Pings,
		PingInterval: j.cfg.PingInterval,
	})
	if err != nil && id != 0 && s.committedAnyway(id) {
		s.log.Warn("create run reported an error but committed", "run_id", id, "err", err)
		err = nil
	}
	if err != nil {
		<-s.slots
		s.log.Error("create run", "run_id", id, "err", err)
		httpError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	j.id = id
	s.queue <- j // never blocks: a slot is held
	s.log.Info("run queued", "run_id", id, "target", j.target.Name, "caller", callerName(r))
	w.Header().Set("Location", "/runs/"+strconv.FormatInt(id, 10))
	writeJSON(w, http.StatusAccepted, RunAccepted{ID: id, Status: "queued"})
}

// committedAnyway checks whether run id exists after CreateRun failed: the error may have come
// after the COMMIT (timeout, dropped connection). Then the run must be queued, not left
// 'queued' forever. A failed check counts as not committed; such a row is swept on restart.
func (s *Service) committedAnyway(id int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), createRunTimeout)
	defer cancel()
	_, err := s.opt.Store.GetRun(ctx, id)
	return err == nil
}

// newJob validates the request against the allowlist and measurement limits.
func (s *Service) newJob(req RunRequest) (job, error) {
	t, ok := s.targets[req.Target]
	if !ok {
		return job{}, fmt.Errorf("unknown target %q (see GET /targets)", req.Target)
	}
	cfg, err := s.runConfig(t, req)
	if err != nil {
		return job{}, err
	}
	if err := measurement.ValidateKinds(req.Tests); err != nil {
		return job{}, err
	}
	return job{target: t, cfg: cfg, tests: resolveTests(req.Tests)}, nil
}

// runConfig builds the measurement config of a request; unset fields take the defaults.
func (s *Service) runConfig(t Target, req RunRequest) (measurement.RunConfig, error) {
	cfg := measurement.RunConfig{BaseURL: t.URI, Duration: DefaultDuration, Streams: 1, Pings: req.Pings,
		Grace: s.opt.Grace, DataTimeout: s.opt.DataTimeout}
	// "" and "0s" differ: unset takes the default, an explicit 0 means back-to-back
	cfg.PingInterval = measurement.DefaultPingInterval
	for _, f := range []struct {
		name, value string
		dst         *time.Duration
	}{
		{"duration", req.Duration, &cfg.Duration},
		{"warmup", req.Warmup, &cfg.Warmup},
		{"ping_interval", req.PingInterval, &cfg.PingInterval},
		{"lease_wait", req.LeaseWait, &cfg.LeaseWait},
	} {
		if err := parseDurationField(f.name, f.value, f.dst); err != nil {
			return measurement.RunConfig{}, err
		}
	}
	if cfg.Pings == 0 {
		cfg.Pings = measurement.DefaultPings
	}
	if err := checkRunLimits(req, cfg); err != nil {
		return measurement.RunConfig{}, err
	}
	if err := cfg.Validate(); err != nil {
		return measurement.RunConfig{}, err
	}
	return cfg, nil
}

// checkRunLimits checks the values that were set in the request against the service limits.
func checkRunLimits(req RunRequest, cfg measurement.RunConfig) error {
	if req.PingInterval != "" && (cfg.PingInterval < 0 || cfg.PingInterval > measurement.MaxDuration) {
		return fmt.Errorf("ping_interval must be 0..%v", measurement.MaxDuration)
	}
	if req.LeaseWait != "" && (cfg.LeaseWait <= 0 || cfg.LeaseWait > maxLeaseWait) {
		return fmt.Errorf("lease_wait must be positive and <= %v", maxLeaseWait)
	}
	if cfg.Pings > maxPings {
		return fmt.Errorf("pings must be <= %d", maxPings)
	}
	return nil
}

// parseDurationField sets dst from value when value is set; an empty value keeps dst.
func parseDurationField(name, value string, dst *time.Duration) error {
	if value == "" {
		return nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*dst = d
	return nil
}

// resolveTests returns the requested tests in execution order; no tests means all of them.
func resolveTests(requested []measurement.Kind) []measurement.Kind {
	tests := []measurement.Kind{}
	for _, k := range measurement.AllKinds {
		if len(requested) == 0 || slices.Contains(requested, k) {
			tests = append(tests, k)
		}
	}
	return tests
}

func (s *Service) getRun(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		httpError(w, http.StatusBadRequest, "invalid id")
		return
	}
	run, err := s.opt.Store.GetRun(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		httpError(w, http.StatusNotFound, "run not found")
		return
	}
	if err != nil {
		s.dbError(w, "get run", err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (s *Service) listRuns(w http.ResponseWriter, r *http.Request) {
	limit := 20
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 1000 {
			httpError(w, http.StatusBadRequest, "limit must be 1..1000")
			return
		}
		limit = n
	}
	runs, err := s.opt.Store.ListRuns(r.Context(), limit)
	if err != nil {
		s.dbError(w, "list runs", err)
		return
	}
	writeJSON(w, http.StatusOK, runs)
}

func (s *Service) listTargets(w http.ResponseWriter, _ *http.Request) {
	out := make([]TargetInfo, 0, len(s.opt.Targets))
	for _, t := range s.opt.Targets {
		out = append(out, TargetInfo{Name: t.Name, URI: t.URI, Description: t.Description})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) analytics(w http.ResponseWriter, r *http.Request) {
	q, err := analyticsQuery(r.URL.Query(), time.Now())
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	a, err := s.opt.Store.Analytics(r.Context(), q)
	if err != nil {
		s.dbError(w, "analytics", err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

// analyticsQuery parses and validates GET /analytics parameters; errors are for the caller.
func analyticsQuery(qs url.Values, now time.Time) (store.AnalyticsQuery, error) {
	q := store.AnalyticsQuery{Target: qs.Get("target"), Bucket: time.Hour, Top: 3}
	since := 24 * time.Hour
	var err error
	if v := qs.Get("since"); v != "" {
		if since, err = time.ParseDuration(v); err != nil || since <= 0 || since > maxSince {
			return q, errors.New("since must be a positive duration up to " + maxSince.String() + ", e.g. 24h")
		}
	}
	q.Since = now.Add(-since)
	if v := qs.Get("bucket"); v != "" {
		if q.Bucket, err = time.ParseDuration(v); err != nil {
			return q, errors.New("bucket must be a duration, e.g. 1h")
		}
	}
	if v := qs.Get("top"); v != "" {
		if q.Top, err = strconv.Atoi(v); err != nil {
			return q, errors.New("top must be a number")
		}
	}
	return q, q.Validate()
}

func (s *Service) dbError(w http.ResponseWriter, what string, err error) {
	s.log.Error(what, "err", err)
	httpError(w, http.StatusServiceUnavailable, "database error")
}

// callerName is the CN of the verified client certificate (for logs).
func callerName(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}
	return r.TLS.PeerCertificates[0].Subject.CommonName
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		slog.Warn("encode response", "err", err)
	}
}

func httpError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
