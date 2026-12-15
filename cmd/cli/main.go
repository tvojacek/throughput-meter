// Command cli controls the Client service over its mTLS API.
//
//	cli targets
//	cli run -target name [-tests latency,download,upload] [-duration 5s] [-warmup 1s] [-pings 10] [-ping-interval 100ms] [-lease-wait 2m] [-wait [-wait-timeout 15m]]
//	cli get <id>
//	cli list [-limit 20]
//	cli stats [-since 24h] [-target name] [-bucket 1h] [-top 3]
//
// Output is the JSON returned by the API.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tvojacek/throughput-meter/internal/config"
	"github.com/tvojacek/throughput-meter/internal/mtls"
)

const usage = `usage: cli [global flags] <command> [flags]

commands:
  targets                 list allowlisted targets
  run                     queue a run (-target, -tests, -duration, -warmup, -pings, -ping-interval, -lease-wait, -wait)
  get <id>                show a run with its subtests
  list                    latest runs (-limit)
  stats                   analytics (-since, -target, -bucket, -top)

global flags:
`

// Config of the CLI (global flags, env defaults).
type Config struct {
	API      string
	CAFile   string
	CertFile string
	KeyFile  string
	Timeout  time.Duration
}

func (c Config) Validate() error {
	if c.API == "" {
		return errors.New("-api or CLIENT_API is required, e.g. https://<client>:8443")
	}
	u, err := url.Parse(c.API)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return fmt.Errorf("api %q must be an https URL", c.API)
	}
	if c.CAFile == "" || c.CertFile == "" || c.KeyFile == "" {
		return errors.New("ca, cert and key are required (mTLS only)")
	}
	if c.Timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	return nil
}

func main() {
	if err := run(os.Args[1:], &config.Env{}, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "cli:", err)
		os.Exit(1)
	}
}

func run(args []string, env *config.Env, out io.Writer) error {
	c, fs, err := parseArgs(args, env)
	if err != nil {
		return err
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return errors.New("missing command")
	}
	api, err := newAPI(c)
	if err != nil {
		return err
	}
	return dispatch(api, out, fs, fs.Arg(0), fs.Args()[1:])
}

// parseArgs reads the global flags (their defaults come from env) and validates them.
func parseArgs(args []string, env *config.Env) (Config, *flag.FlagSet, error) {
	var c Config
	fs := flag.NewFlagSet("cli", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(fs.Output(), usage); fs.PrintDefaults() }
	fs.StringVar(&c.API, "api", env.String("CLIENT_API", ""), "Client service API, required, e.g. https://<client>:8443 (env CLIENT_API)")
	fs.StringVar(&c.CAFile, "ca", env.String("TLS_CA", "/certs/ca-api.crt"), "API CA (env TLS_CA)")
	fs.StringVar(&c.CertFile, "cert", env.String("TLS_CERT", "/certs/api.crt"), "API user certificate (env TLS_CERT)")
	fs.StringVar(&c.KeyFile, "key", env.String("TLS_KEY", "/certs/api.key"), "API user key (env TLS_KEY)")
	fs.DurationVar(&c.Timeout, "timeout", env.Duration("TIMEOUT", 10*time.Second), "per request timeout (env TIMEOUT)")
	if err := env.Err(); err != nil {
		return Config{}, nil, err
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, nil, err
	}
	if err := c.Validate(); err != nil {
		return Config{}, nil, err
	}
	return c, fs, nil
}

// dispatch runs the command named by the first positional argument.
func dispatch(api *apiClient, out io.Writer, fs *flag.FlagSet, cmd string, rest []string) error {
	switch cmd {
	case "targets":
		if len(rest) > 0 {
			return extraArgs("targets", rest)
		}
		return api.print(out, http.MethodGet, "/targets", nil)
	case "run":
		return api.runCmd(out, rest)
	case "get":
		return getRun(api, out, rest)
	case "list":
		return listRuns(api, out, rest)
	case "stats":
		return runStats(api, out, rest)
	default:
		fs.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}

// extraArgs is the error for arguments a command does not take: flag parsing stops at the
// first of them, so the flags after it would be silently ignored.
func extraArgs(cmd string, args []string) error {
	return fmt.Errorf("%s: unexpected argument %q (flags go before it; lists are comma separated)", cmd, args[0])
}

func getRun(api *apiClient, out io.Writer, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: cli get <id>")
	}
	if _, err := strconv.ParseInt(args[0], 10, 64); err != nil {
		return fmt.Errorf("invalid id %q", args[0])
	}
	return api.print(out, http.MethodGet, "/runs/"+args[0], nil)
}

func listRuns(api *apiClient, out io.Writer, args []string) error {
	f := flag.NewFlagSet("list", flag.ContinueOnError)
	limit := f.Int("limit", 20, "number of runs")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return extraArgs("list", f.Args())
	}
	return api.print(out, http.MethodGet, "/runs?limit="+strconv.Itoa(*limit), nil)
}

func runStats(api *apiClient, out io.Writer, args []string) error {
	f := flag.NewFlagSet("stats", flag.ContinueOnError)
	since := f.Duration("since", 24*time.Hour, "time window")
	target := f.String("target", "", "only this target")
	bucket := f.Duration("bucket", time.Hour, "trend bucket")
	top := f.Int("top", 3, "best/worst runs per target and direction")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return extraArgs("stats", f.Args())
	}
	q := url.Values{"since": {since.String()}, "bucket": {bucket.String()}, "top": {strconv.Itoa(*top)}}
	if *target != "" {
		q.Set("target", *target)
	}
	return api.print(out, http.MethodGet, "/analytics?"+q.Encode(), nil)
}

type apiClient struct {
	base    string
	http    *http.Client
	timeout time.Duration
}

func newAPI(c Config) (*apiClient, error) {
	tlsCfg, err := mtls.Load(c.CAFile, c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(c.API)
	if err != nil {
		return nil, fmt.Errorf("api url: %w", err)
	}
	tlsCfg.ServerName = u.Hostname()
	ct, err := mtls.ClientConfig(tlsCfg)
	if err != nil {
		return nil, err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil // mTLS straight to the API, never an environment proxy
	tr.TLSClientConfig = ct
	tr.ForceAttemptHTTP2 = false // custom TLS config + false = HTTP/1.1 only, like the server
	// No redirects: the request must stay on the API host over mTLS.
	hc := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &apiClient{base: strings.TrimRight(c.API, "/"), http: hc, timeout: c.Timeout}, nil
}

// maxResponse caps a response body; a larger one is an error, never silently cut JSON.
const maxResponse = 16 << 20

// do sends a request and returns the body; non-2xx is an error with the API message.
func (a *apiClient) do(method, path string, body any) ([]byte, error) {
	return a.doCtx(context.Background(), method, path, body)
}

// doCtx is do bounded by both ctx and the per request timeout.
func (a *apiClient) doCtx(parent context.Context, method, path string, body any) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(parent, a.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, rd) //nolint:gosec // G704: base URL and path come from the operator (flags) and the CLI arguments, not untrusted input
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.http.Do(req) //nolint:gosec // G704: request built from operator-supplied base URL, see above
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxResponse {
		return nil, fmt.Errorf("%s %s: response larger than %d MiB (for stats use a shorter -since or a larger -bucket)", method, path, maxResponse>>20)
	}
	if err := checkStatus(method, path, resp.StatusCode, data); err != nil {
		return nil, err
	}
	return data, nil
}

// checkStatus turns a non-2xx response into an error, with the API message when there is one.
func checkStatus(method, path string, status int, data []byte) error {
	if status/100 == 2 {
		return nil
	}
	var e struct{ Error string }
	if json.Unmarshal(data, &e) == nil && e.Error != "" {
		return fmt.Errorf("%s %s: %d %s", method, path, status, e.Error)
	}
	return fmt.Errorf("%s %s: status %d", method, path, status)
}

func (a *apiClient) print(out io.Writer, method, path string, body any) error {
	data, err := a.do(method, path, body)
	if err != nil {
		return err
	}
	_, err = out.Write(data)
	return err
}

func (a *apiClient) runCmd(out io.Writer, args []string) error {
	f := flag.NewFlagSet("run", flag.ContinueOnError)
	target := f.String("target", "", "target name (required; see `cli targets`)")
	tests := f.String("tests", "", "comma separated: latency,download,upload (default all)")
	duration := f.Duration("duration", 5*time.Second, "measured transfer time")
	warmup := f.Duration("warmup", 0, "unmeasured time before it")
	pings := f.Int("pings", 0, "latency samples (0 = server default)")
	// a string, not a duration flag: unset (server default) and "0s" (back-to-back) differ
	pingInterval := f.String("ping-interval", "", "gap between pings, e.g. 100ms; 0s = back-to-back if the target allows it (default: server default)")
	leaseWait := f.Duration("lease-wait", 0, "how long the run waits for a busy target (0 = server default, 2m)")
	wait := f.Bool("wait", false, "poll until the run finishes, then print it")
	waitTimeout := f.Duration("wait-timeout", 15*time.Minute, "with -wait: give up after this long (queue wait included)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return extraArgs("run", f.Args())
	}
	if *target == "" {
		return errors.New("-target is required (list targets with: cli targets)")
	}
	if *waitTimeout <= 0 {
		return errors.New("wait-timeout must be positive")
	}
	req, err := buildRunRequest(runFlags{
		target: *target, tests: *tests, duration: *duration, warmup: *warmup,
		pings: *pings, pingInterval: *pingInterval, leaseWait: *leaseWait,
	})
	if err != nil {
		return err
	}
	data, err := a.do(http.MethodPost, "/runs", req)
	if err != nil {
		return err
	}
	if !*wait {
		_, err = out.Write(data)
		return err
	}
	var acc struct{ ID int64 }
	if err := json.Unmarshal(data, &acc); err != nil {
		return err
	}
	return a.waitRun(out, acc.ID, *waitTimeout)
}

// runFlags are the values of `cli run` after parsing.
type runFlags struct {
	target, tests, pingInterval string
	duration, warmup, leaseWait time.Duration
	pings                       int
}

// buildRunRequest builds the POST /runs body; only the flags that are set are sent.
func buildRunRequest(f runFlags) (map[string]any, error) {
	req := map[string]any{"target": f.target, "duration": f.duration.String(), "warmup": f.warmup.String()}
	if f.pings < 0 {
		return nil, errors.New("pings must not be negative")
	}
	if f.pings > 0 {
		req["pings"] = f.pings
	}
	if f.pingInterval != "" {
		if _, err := time.ParseDuration(f.pingInterval); err != nil {
			return nil, fmt.Errorf("ping-interval: %w", err)
		}
		req["ping_interval"] = f.pingInterval
	}
	if f.leaseWait < 0 {
		return nil, errors.New("lease-wait must not be negative")
	}
	if f.leaseWait > 0 {
		req["lease_wait"] = f.leaseWait.String()
	}
	if f.tests != "" {
		req["tests"] = strings.Split(f.tests, ",")
	}
	return req, nil
}

// waitRun polls GET /runs/<id> until the run is no longer queued or running, then prints it.
// One deadline covers the whole wait, including a GET in progress.
func (a *apiClient) waitRun(out io.Writer, id int64, timeout time.Duration) error {
	path := "/runs/" + strconv.FormatInt(id, 10)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stillWaiting := func(status string) error {
		return fmt.Errorf("run %d still %s after %v (check later: cli get %d)", id, status, timeout, id)
	}
	status := "queued"
	for {
		data, err := a.doCtx(ctx, http.MethodGet, path, nil)
		if err != nil {
			if ctx.Err() != nil {
				return stillWaiting(status)
			}
			return err
		}
		var r struct{ Status string }
		if err = json.Unmarshal(data, &r); err != nil {
			return err
		}
		if r.Status != "queued" && r.Status != "running" {
			_, err = out.Write(data)
			return err
		}
		status = r.Status
		select {
		case <-ctx.Done():
			return stillWaiting(status)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
