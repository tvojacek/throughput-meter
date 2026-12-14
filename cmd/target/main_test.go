package main

import (
	"strings"
	"testing"

	"github.com/tvojacek/throughput-meter/internal/config/configtest"
	"github.com/tvojacek/throughput-meter/internal/measurement"
)

func TestParseConfig(t *testing.T) {
	c, err := parseConfig(nil, configtest.Env(nil))
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.Listen != ":8443" || c.CertFile != "/certs/measurement.crt" || c.Limits != measurement.DefaultLimits() {
		t.Fatalf("defaults %+v", c)
	}
	// env sets the default, flag wins
	c, err = parseConfig([]string{"-listen", ":9000"}, configtest.Env(map[string]string{"LISTEN_ADDR": ":7000", "TLS_CERT": "/x.crt"}))
	if err != nil || c.Listen != ":9000" || c.CertFile != "/x.crt" {
		t.Fatalf("%+v %v", c, err)
	}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
	}{
		"invalid env":       {nil, map[string]string{"SHUTDOWN_TIMEOUT": "5"}},
		"small buffer":      {[]string{"-random-buffer-size", "10"}, nil},
		"empty key":         {[]string{"-key", ""}, nil},
		"unknown flag":      {[]string{"-nope"}, nil},
		"zero shutdown":     {[]string{"-shutdown-timeout", "0s"}, nil},
		"zero max duration": {[]string{"-max-duration", "0s"}, nil},
		"max duration > 1h": {nil, map[string]string{"MAX_DURATION": "2h"}},
	} {
		if _, err := parseConfig(tc.args, configtest.Env(tc.env)); err == nil {
			t.Errorf("%s: expected error", name)
		} else if testing.Verbose() {
			t.Logf("%s: %v", name, strings.TrimSpace(err.Error()))
		}
	}
}
