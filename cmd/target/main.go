// Command target is the Target service: the counterpart of the speed test.
// It serves GET /ping, GET /download and POST /upload over mutual TLS.
// One transfer runs at a time (another one gets 429). It has no database and no state.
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
	fs.DurationVar(&c.Limits.MaxDuration, "max-duration", env.Duration("MAX_DURATION", def.MaxDuration), "limit of one transfer, warm-up included (env MAX_DURATION)")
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
// max duration + the upload grace (the handler cuts it first; these only catch a stuck one),
// idle keep-alive connections are closed after a minute.
func newServer(c Config, t *measurement.Target, tlsCfg mtls.Config) (*http.Server, error) {
	srvTLS, err := mtls.ServerConfig(tlsCfg)
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              c.Listen,
		Handler:           t.Handler(),
		TLSConfig:         srvTLS,
		Protocols:         mtls.ServerProtocols(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       c.Limits.MaxRequest() + 5*time.Second,
		WriteTimeout:      c.Limits.MaxRequest() + 5*time.Second,
		IdleTimeout:       time.Minute,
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
