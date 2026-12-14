// Package config provides flag defaults taken from environment variables.
//
// Every setting is a std flag whose default comes from an env var, so a service can be
// configured in compose (env) or on the command line (flag wins). An env var with an
// invalid value is an error at startup, never silently replaced by the built-in default.
//
//	env := config.Env{}
//	fs.DurationVar(&c.Timeout, "timeout", env.Duration("TIMEOUT", 5*time.Second), "...")
//	if err := env.Err(); err != nil { ... }
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Env reads env vars and collects parse errors. The zero value uses os.LookupEnv.
type Env struct {
	Lookup func(string) (string, bool) // replaced in tests
	errs   []error
}

func (e *Env) lookup(key string) (string, bool) {
	if e.Lookup != nil {
		return e.Lookup(key)
	}
	return os.LookupEnv(key)
}

// String returns the env value, or def when unset or empty.
func (e *Env) String(key, def string) string {
	if v, ok := e.lookup(key); ok && v != "" {
		return v
	}
	return def
}

// Duration parses the env value as time.Duration (e.g. "5s").
func (e *Env) Duration(key string, def time.Duration) time.Duration {
	v, ok := e.lookup(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("env %s=%q: %w", key, v, err))
		return def
	}
	return d
}

// Int parses the env value as a decimal int.
func (e *Env) Int(key string, def int) int {
	v, ok := e.lookup(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("env %s=%q: %w", key, v, err))
		return def
	}
	return n
}

// Err returns all parse errors (nil when every env var was valid).
func (e *Env) Err() error { return errors.Join(e.errs...) }
