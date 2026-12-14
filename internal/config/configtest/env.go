// Package configtest provides configuration helpers for tests.
package configtest

import "github.com/tvojacek/throughput-meter/internal/config"

// Env looks up variables in values. A nil map represents an empty environment.
func Env(values map[string]string) *config.Env {
	return &config.Env{Lookup: func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}}
}
