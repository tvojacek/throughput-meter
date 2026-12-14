// Command target is the Target service: the counterpart of the speed test.
// It serves POST/DELETE /session, GET /ping, GET /download and POST /upload over mutual TLS.
// One run at a time holds the Target through a session (others get 429). It has no database;
// its only state is the current session, in memory.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tvojacek/throughput-meter/internal/config"
	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/mtls"
)

// Config of the Target service. Every field is a flag with an env default.
type Config struct {
	Listen           string
	CAFile           string
	CertFile         string
	KeyFile          string
	RandomBufferSize int
	ShutdownTimeout  time.Duration
	Limits           measurement.Limits
}

func parseConfig(args []string, env *config.Env) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("target", flag.ContinueOnError)
	fs.StringVar(&c.Listen, "listen", env.String("LISTEN_ADDR", ":8443"), "listen address (env LISTEN_ADDR)")
	fs.StringVar(&c.CAFile, "ca", env.String("TLS_CA", "/certs/ca-measurement.crt"), "measurement CA certificate (env TLS_CA)")
	fs.StringVar(&c.CertFile, "cert", env.String("TLS_CERT", "/certs/measurement.crt"), "own certificate (env TLS_CERT)")
	fs.StringVar(&c.KeyFile, "key", env.String("TLS_KEY", "/certs/measurement.key"), "own key (env TLS_KEY)")
	fs.IntVar(&c.RandomBufferSize, "random-buffer-size", env.Int("RANDOM_BUFFER_SIZE", measurement.DefaultRandomBufferSize), "random data repeated during transfers, in bytes; not the amount transferred (env RANDOM_BUFFER_SIZE)")
	fs.DurationVar(&c.ShutdownTimeout, "shutdown-timeout", env.Duration("SHUTDOWN_TIMEOUT", 5*time.Second), "graceful shutdown limit (env SHUTDOWN_TIMEOUT)")
	def := measurement.DefaultLimits()
	l := &c.Limits
	fs.DurationVar(&l.MinPingInterval, "min-ping-interval", env.Duration("MIN_PING_INTERVAL", def.MinPingInterval), "shortest gap between pings of a session, 0 allows back-to-back (env MIN_PING_INTERVAL)")
	fs.IntVar(&l.MaxPings, "max-pings", env.Int("MAX_PINGS", def.MaxPings), "timed pings per session (env MAX_PINGS)")
	fs.DurationVar(&l.MaxLatency, "max-latency", env.Duration("MAX_LATENCY", def.MaxLatency), "limit of the whole latency phase (env MAX_LATENCY)")
	fs.DurationVar(&l.MaxDuration, "max-duration", env.Duration("MAX_DURATION", def.MaxDuration), "limit of one transfer, warm-up included (env MAX_DURATION)")
	fs.DurationVar(&l.Grace, "grace", env.Duration("GRACE", def.Grace), "default grace per transfer, also the minimum (env GRACE)")
	fs.DurationVar(&l.MaxGrace, "max-grace", env.Duration("MAX_GRACE", def.MaxGrace), "largest grace a client may ask for (env MAX_GRACE)")
	fs.DurationVar(&l.IdleTimeout, "idle-timeout", env.Duration("SESSION_IDLE_TIMEOUT", def.IdleTimeout), "session ends after this long without a request in progress (env SESSION_IDLE_TIMEOUT)")
	fs.DurationVar(&l.Drain, "drain", env.Duration("SESSION_DRAIN", def.Drain), "after an abnormal session end, wait this long before the next session (env SESSION_DRAIN)")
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
	switch {
	case c.Listen == "":
		return errors.New("listen address is required")
	case c.CAFile == "" || c.CertFile == "" || c.KeyFile == "":
		return errors.New("ca, cert and key are required (mTLS only)")
	case c.RandomBufferSize < 64*1024 || c.RandomBufferSize > 64<<20:
		return fmt.Errorf("random buffer size %d out of range 64 KiB..64 MiB", c.RandomBufferSize)
	case c.ShutdownTimeout <= 0:
		return errors.New("shutdown timeout must be positive")
	}
	return c.Limits.Validate()
}

// newServer sets timeouts: headers must come quickly, a transfer may take up to
// max duration + max grace (the session cuts it first; these only catch a stuck handler),
// idle keep-alive connections are closed after a minute, or after max latency when that is
// longer (a ping interval can be that long and pings share one connection).
func newServer(c Config, t *measurement.Target, tlsCfg mtls.Config) (*http.Server, error) {
	srvTLS, err := mtls.ServerConfig(tlsCfg)
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              c.Listen,
		Handler:           t.Handler(),
		ConnContext:       t.ConnContext, // a session resets its own connections
		TLSConfig:         srvTLS,
		Protocols:         mtls.ServerProtocols(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       c.Limits.MaxRequest() + 5*time.Second,
		WriteTimeout:      c.Limits.MaxRequest() + 5*time.Second,
		IdleTimeout:       max(time.Minute, c.Limits.MaxLatency),
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
	}, nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("target", "err", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	c, err := parseConfig(args, &config.Env{})
	if err != nil {
		return err
	}
	tlsCfg, err := mtls.Load(c.CAFile, c.CertFile, c.KeyFile)
	if err != nil {
		return err
	}
	payload, err := measurement.NewRandomBuffer(c.RandomBufferSize)
	if err != nil {
		return err
	}
	srv, err := newServer(c, measurement.NewTarget(payload, c.Limits), tlsCfg)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServeTLS("", "") }()
	name, err := tlsCfg.CommonName()
	if err != nil {
		slog.Warn("certificate name", "err", err)
	}
	slog.Info("target listening", "addr", c.Listen, "name", name)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	slog.Info("target shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), c.ShutdownTimeout)
	defer cancel()
	return srv.Shutdown(sctx)
}
