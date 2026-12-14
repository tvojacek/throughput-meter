// Package inventory loads the deployment inventory: config/targets.json, config/clients.json
// and config/api-users.json. Used by gencerts (who gets a certificate) and by the Client
// service (target allowlist).
package inventory

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
)

// Target is one entry of targets.json.
// The same file is the Client service allowlist: only listed targets can be tested.
type Target struct {
	Name        string `json:"name"`
	URI         string `json:"uri"`
	Description string `json:"description"`
}

// Identity is one entry of clients.json or api-users.json: a named holder of a certificate.
type Identity struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// Names are used in file and directory names (and as DNS SAN of the API certificate),
// so they are restricted to a DNS label.
var nameRegEx = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func validName(name string) error {
	if !nameRegEx.MatchString(name) {
		return fmt.Errorf("invalid name %q: use lowercase letters, digits and '-' (DNS label)", name)
	}
	return nil
}

// LoadTargets reads and validates targets.json.
func LoadTargets(path string) ([]Target, error) {
	var targets []Target
	if err := loadJSON(path, &targets); err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("%s: no targets", path)
	}
	seen := map[string]bool{}
	for _, t := range targets {
		if err := validName(t.Name); err != nil {
			return nil, fmt.Errorf("%s: target: %w", path, err)
		}
		if seen[t.Name] {
			return nil, fmt.Errorf("%s: duplicate target %q", path, t.Name)
		}
		seen[t.Name] = true
		if _, err := t.Host(); err != nil {
			return nil, fmt.Errorf("%s: target %q: %w", path, t.Name, err)
		}
	}
	return targets, nil
}

// LoadClients reads and validates clients.json (measurement clients = Client services).
func LoadClients(path string) ([]Identity, error) { return loadIdentities(path, "client") }

// LoadAPIUsers reads and validates api-users.json (callers of the Client API, e.g. the CLI).
// Same format as clients.json.
func LoadAPIUsers(path string) ([]Identity, error) { return loadIdentities(path, "api-user") }

func loadIdentities(path, what string) ([]Identity, error) {
	var ids []Identity
	if err := loadJSON(path, &ids); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%s: no %ss", path, what)
	}
	seen := map[string]bool{}
	for _, c := range ids {
		if err := validName(c.Name); err != nil {
			return nil, fmt.Errorf("%s: %s: %w", path, what, err)
		}
		if seen[c.Name] {
			return nil, fmt.Errorf("%s: duplicate %s %q", path, what, c.Name)
		}
		seen[c.Name] = true
	}
	return ids, nil
}

// loadJSON decodes strictly: unknown fields (typos) and data after the value are errors.
func loadJSON(path string, v any) error {
	data, err := os.ReadFile(path) //nolint:gosec // G304: path from operator flags or config, not untrusted input
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("%s: unexpected data after JSON value", path)
	}
	return nil
}

// Host returns the host part of URI (no port). The URI must be https://host[:port] (a
// trailing slash is accepted): https because targets always use mTLS, and nothing else
// because the Client appends the contract paths (/session, /ping, ...) to it.
func (t Target) Host() (string, error) {
	u, err := url.Parse(t.URI)
	if err != nil {
		return "", fmt.Errorf("invalid uri %q: %w", t.URI, err)
	}
	if u.Scheme != "https" {
		return "", fmt.Errorf("uri %q: scheme must be https", t.URI)
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("uri %q: missing host", t.URI)
	}
	if err := onlyHostPort(u); err != nil {
		return "", fmt.Errorf("uri %q: %w", t.URI, err)
	}
	return u.Hostname(), nil
}

// onlyHostPort refuses anything after the host and port, and a port outside 1..65535.
func onlyHostPort(u *url.URL) error {
	// what is left after removing host and port, and an accepted trailing slash
	rest := *u
	rest.Scheme, rest.Host = "", ""
	if rest.Path == "/" {
		rest.Path = ""
	}
	if rest != (url.URL{}) {
		return errors.New("must be https://host[:port], without user, path, query or fragment")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return errors.New("port must be 1..65535")
		}
	}
	return nil
}
