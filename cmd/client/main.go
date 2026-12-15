// Command client is the Client service: it accepts runs over an mTLS API, measures them
// one at a time against allowlisted targets and stores everything in PostgreSQL.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tvojacek/throughput-meter/internal/clientsvc"
	"github.com/tvojacek/throughput-meter/internal/config"
	"github.com/tvojacek/throughput-meter/internal/inventory"
	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/mtls"
	"github.com/tvojacek/throughput-meter/internal/store"
)

// Config of the Client service. Every field is a flag with an env default.
type Config struct {
	Listen           string
	CAFile           string // measurement CA: verifies targets
	CertFile         string // measurement client cert (to targets), CN = client name
	KeyFile          string
	APICAFile        string // API CA: verifies API users calling the API
	APICertFile      string // API server cert
	APIKeyFile       string
	TargetsFile      string
	DBHost           string
	DBPort           int
	DBName           string
	DBUser           string
	DBPassFile       string
	QueueSize        int
	RandomBufferSize int
	DrainTimeout     time.Duration
	StartTimeout     time.Duration
	Grace            time.Duration // requested per transfer, 0 = the Target's
	DataTimeout      time.Duration // a transfer that moves no data this long fails
}

// defaultGrace is asked from the Target per transfer. On a slow link the data still in the
// socket buffers after the planned duration needs seconds to drain (docs/evaluation.md):
// the Target's own 3s default fails transfers below ~10 Mbit/s, 10s holds down to ~3 Mbit/s.
const defaultGrace = 10 * time.Second

func parseConfig(args []string, env *config.Env) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	fs.StringVar(&c.Listen, "listen", env.String("LISTEN_ADDR", ":8443"), "API listen address (env LISTEN_ADDR)")
	fs.StringVar(&c.CAFile, "ca", env.String("TLS_CA", "/certs/ca-measurement.crt"), "measurement CA, verifies targets (env TLS_CA)")
	fs.StringVar(&c.CertFile, "cert", env.String("TLS_CERT", "/certs/measurement.crt"), "measurement client certificate, CN = client name (env TLS_CERT)")
	fs.StringVar(&c.KeyFile, "key", env.String("TLS_KEY", "/certs/measurement.key"), "measurement client key (env TLS_KEY)")
	fs.StringVar(&c.APICAFile, "api-ca", env.String("API_TLS_CA", "/certs/ca-api.crt"), "API CA, verifies API users (env API_TLS_CA)")
	fs.StringVar(&c.APICertFile, "api-cert", env.String("API_TLS_CERT", "/certs/api.crt"), "API server certificate (env API_TLS_CERT)")
	fs.StringVar(&c.APIKeyFile, "api-key", env.String("API_TLS_KEY", "/certs/api.key"), "API server key (env API_TLS_KEY)")
	fs.StringVar(&c.TargetsFile, "targets", env.String("TARGETS_FILE", "/config/targets.json"), "target allowlist (env TARGETS_FILE)")
	fs.StringVar(&c.DBHost, "db-host", env.String("DB_HOST", "db"), "PostgreSQL host (env DB_HOST)")
	fs.IntVar(&c.DBPort, "db-port", env.Int("DB_PORT", 5432), "PostgreSQL port (env DB_PORT)")
	fs.StringVar(&c.DBName, "db-name", env.String("DB_NAME", "speedtest"), "database (env DB_NAME)")
	fs.StringVar(&c.DBUser, "db-user", env.String("DB_USER", "throughput_client"), "database login (env DB_USER)")
	fs.StringVar(&c.DBPassFile, "db-password-file", env.String("DB_PASSWORD_FILE", "/run/client/password"), "file with the database password (env DB_PASSWORD_FILE)")
	fs.IntVar(&c.QueueSize, "queue-size", env.Int("QUEUE_SIZE", 10), "max waiting runs, more -> 409 (env QUEUE_SIZE)")
	fs.IntVar(&c.RandomBufferSize, "random-buffer-size", env.Int("RANDOM_BUFFER_SIZE", measurement.DefaultRandomBufferSize), "random data repeated during transfers, in bytes; not the amount transferred (env RANDOM_BUFFER_SIZE)")
	fs.DurationVar(&c.DrainTimeout, "drain-timeout", env.Duration("DRAIN_TIMEOUT", 10*time.Second), "on shutdown, how long to keep writing results (env DRAIN_TIMEOUT)")
	fs.DurationVar(&c.StartTimeout, "start-timeout", env.Duration("START_TIMEOUT", 30*time.Second), "how long to wait for the database at startup (env START_TIMEOUT)")
	fs.DurationVar(&c.Grace, "grace", env.Duration("GRACE", defaultGrace), "grace per transfer asked from the target, which clamps it to its range; 0 = the target's default (env GRACE)")
	fs.DurationVar(&c.DataTimeout, "data-timeout", env.Duration("DATA_TIMEOUT", measurement.DefaultDataTimeout), "a download or upload that moves no data this long fails (env DATA_TIMEOUT)")
	if err := env.Err(); err != nil {
		return c, err
	}
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	return c, c.Validate()
}

// Validate checks values that flag parsing accepts but the service cannot use.
func (c Config) Validate() error {
	if err := c.validateFiles(); err != nil {
		return err
	}
	if err := c.validateDB(); err != nil {
		return err
	}
	return c.validateLimits()
}

// validateFiles checks the listen address and the files that must be set (mTLS only).
func (c Config) validateFiles() error {
	switch {
	case c.Listen == "":
		return errors.New("listen address is required")
	case c.CAFile == "" || c.CertFile == "" || c.KeyFile == "":
		return errors.New("ca, cert and key are required (mTLS only)")
	case c.APICAFile == "" || c.APICertFile == "" || c.APIKeyFile == "":
		return errors.New("api-ca, api-cert and api-key are required (mTLS only)")
	case c.TargetsFile == "":
		return errors.New("targets file is required")
	}
	return nil
}

func (c Config) validateDB() error {
	switch {
	case c.DBHost == "" || c.DBName == "" || c.DBUser == "" || c.DBPassFile == "":
		return errors.New("db host, name, user and password file are required")
	case c.DBPort < 1 || c.DBPort > 65535:
		return fmt.Errorf("db port %d out of range", c.DBPort)
	}
	return nil
}

// validateLimits checks sizes, timeouts and grace.
func (c Config) validateLimits() error {
	switch {
	case c.QueueSize < 1 || c.QueueSize > 1000:
		return fmt.Errorf("queue size %d out of range 1..1000", c.QueueSize)
	case c.RandomBufferSize < 64*1024 || c.RandomBufferSize > 64<<20:
		return fmt.Errorf("random buffer size %d out of range 64 KiB..64 MiB", c.RandomBufferSize)
	case c.DrainTimeout <= 0 || c.StartTimeout <= 0 || c.DataTimeout <= 0:
		return errors.New("timeouts must be positive")
	case c.Grace < 0 || c.Grace > measurement.MaxDuration:
		return fmt.Errorf("grace must be 0..%v", measurement.MaxDuration)
	}
	return nil
}

// dbConnectionURL builds the connection URL; the password is read from a file (not env: env leaks
// into docker inspect). sslmode=disable: private compose network (see README).
func (c Config) dbConnectionURL() (string, error) {
	pw, err := os.ReadFile(c.DBPassFile)
	if err != nil {
		return "", err
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(c.DBUser, strings.TrimSpace(string(pw))),
		Host:     net.JoinHostPort(c.DBHost, strconv.Itoa(c.DBPort)),
		Path:     "/" + c.DBName,
		RawQuery: "sslmode=disable&application_name=throughput-client&connect_timeout=5",
	}
	return u.String(), nil
}

// newTargetClients builds one mTLS HTTP client per allowlisted target; ServerName = host from
// its uri, checked against the target certificate SAN.
func newTargetClients(list []inventory.Target, tlsCfg mtls.Config) ([]clientsvc.Target, error) {
	out := make([]clientsvc.Target, 0, len(list))
	for _, t := range list {
		host, err := t.Host() // validated by LoadTargets (https, host)
		if err != nil {
			return nil, err
		}
		cfg := tlsCfg
		cfg.ServerName = host
		ct, err := mtls.ClientConfig(cfg)
		if err != nil {
			return nil, err
		}
		out = append(out, clientsvc.Target{
			Name: t.Name, URI: strings.TrimRight(t.URI, "/"), Description: t.Description,
			HTTP: measurement.NewClient(ct),
		})
	}
	return out, nil
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(os.Args[1:]); err != nil {
		slog.Error("client", "err", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	c, err := parseConfig(args, &config.Env{})
	if err != nil {
		return err
	}
	in, err := loadInputs(c)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, svc, err := startService(ctx, c, in)
	if err != nil {
		return err
	}
	defer db.Close()

	apiSrv, err := newAPIServer(c, in.apiTLS, svc.Handler())
	if err != nil {
		return err
	}
	return serve(ctx, c, apiSrv, svc, in)
}

// inputs is everything the service reads from files before it touches the network.
type inputs struct {
	name    string // own CN on the measurement certificate
	targets []clientsvc.Target
	payload []byte
	dbURL   string
	apiTLS  mtls.Config
}

// loadInputs reads certificates, the target allowlist and the DB password and builds the random buffer.
func loadInputs(c Config) (inputs, error) {
	measurementTLS, err := mtls.Load(c.CAFile, c.CertFile, c.KeyFile)
	if err != nil {
		return inputs{}, fmt.Errorf("load measurement certificates failed: %w", err)
	}
	name, err := measurementTLS.CommonName()
	if err != nil {
		return inputs{}, fmt.Errorf("own measurement certificate: %w", err)
	}
	if name == "" {
		return inputs{}, errors.New("own measurement certificate has no CN")
	}

	apiTLS, err := mtls.Load(c.APICAFile, c.APICertFile, c.APIKeyFile)
	if err != nil {
		return inputs{}, fmt.Errorf("load api certificates failed: %w", err)
	}
	list, err := inventory.LoadTargets(c.TargetsFile)
	if err != nil {
		return inputs{}, err
	}
	targets, err := newTargetClients(list, measurementTLS)
	if err != nil {
		return inputs{}, err
	}
	payload, err := measurement.NewRandomBuffer(c.RandomBufferSize)
	if err != nil {
		return inputs{}, err
	}
	dbURL, err := c.dbConnectionURL()
	if err != nil {
		return inputs{}, err
	}
	return inputs{name: name, targets: targets, payload: payload, dbURL: dbURL, apiTLS: apiTLS}, nil
}

// startService opens the database, builds the service and sweeps runs left by a previous process.
func startService(ctx context.Context, c Config, in inputs) (*store.Store, *clientsvc.Service, error) {
	// The DB must be reachable and the crash recovery done at startup, within StartTimeout
	// (compose restarts us otherwise). No API before the sweep: runs of the previous process
	// must not stay queued/running.
	sctx, cancel := context.WithTimeout(ctx, c.StartTimeout)
	defer cancel()
	var db *store.Store
	err := store.Retry(sctx, 200*time.Millisecond, 2*time.Second, func(actx context.Context) error {
		var err error
		db, err = store.Open(actx, in.dbURL)
		return err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("database: %w", err)
	}

	svc, err := clientsvc.New(clientsvc.Options{
		Name: in.name, Store: db, Targets: in.targets, Payload: in.payload, QueueSize: c.QueueSize,
		Grace: c.Grace, DataTimeout: c.DataTimeout,
	})
	if err != nil {
		if cerr := db.Close(); cerr != nil {
			slog.Warn("close database", "err", cerr)
		}
		return nil, nil, err
	}
	// After a crash: runs left queued/running by this client are never re-run.
	err = store.Retry(sctx, 200*time.Millisecond, 2*time.Second, func(actx context.Context) error {
		retryErr := svc.Sweep(actx, "client restarted")
		if retryErr != nil && !store.Permanent(retryErr) {
			slog.Warn("startup sweep failed, retrying", "err", retryErr)
		}
		return retryErr
	})
	if err != nil {
		if cerr := db.Close(); cerr != nil {
			slog.Warn("close database", "err", cerr)
		}
		return nil, nil, fmt.Errorf("startup: %w", err)
	}
	return db, svc, nil
}

// newAPIServer builds the mTLS API server with its timeouts and limits.
func newAPIServer(c Config, apiTLS mtls.Config, h http.Handler) (*http.Server, error) {
	// API: own server cert and API users of the API CA only (measurement certs are rejected)
	srvTLS, err := mtls.ServerConfig(apiTLS)
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              c.Listen,
		Handler:           h,
		TLSConfig:         srvTLS,
		Protocols:         mtls.ServerProtocols(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
	}, nil
}

// serve runs the worker and the API until the API fails or ctx is done, then shuts both down.
func serve(ctx context.Context, c Config, apiSrv *http.Server, svc *clientsvc.Service, in inputs) error {
	runCtx, cancelRuns := context.WithCancel(context.Background())
	drainCtx, cancelDrain := context.WithCancel(context.Background())
	defer cancelDrain()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		svc.Worker(runCtx, drainCtx)
	}()

	errc := make(chan error, 1)
	go func() { errc <- apiSrv.ListenAndServeTLS("", "") }()
	slog.Info("client listening", "addr", c.Listen, "name", in.name, "targets", len(in.targets))

	var serveErr error
	select {
	case serveErr = <-errc:
	case <-ctx.Done():
	}

	// Shutdown: stop the API, cancel the running measurement, let the writer finish
	// within DrainTimeout (then it logs unwritten events), sweep what is left.
	slog.Info("client shutting down")
	hctx, hcancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := apiSrv.Shutdown(hctx); err != nil {
		slog.Warn("api shutdown", "err", err)
	}
	hcancel()
	cancelRuns()
	drainTimer := time.AfterFunc(c.DrainTimeout, cancelDrain)
	<-workerDone
	drainTimer.Stop()
	// a POST /runs still inserting after the API shutdown timed out would commit a 'queued'
	// row after the sweep: wait for it (bounded) so the sweep sees it
	svc.WaitCreates()
	swctx, swcancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := svc.Sweep(swctx, "client shutdown"); err != nil {
		slog.Error("shutdown sweep failed, the next start sweeps again", "err", err)
	}
	swcancel()
	if errors.Is(serveErr, http.ErrServerClosed) {
		return nil
	}
	return serveErr
}
