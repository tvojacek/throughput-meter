package measurement

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// NewClient returns http.Client used for measurement.
// tlsCfg == nil means plain HTTP (tests / localhost comparison); otherwise pass
// mtls.ClientConfig.
// No overall Timeout: duration is controlled per request via context.
//
// Connections close with a TCP RST (linger 0): an aborted upload then discards what is
// still in the send buffer instead of flushing it to the Target after the subtest ended.
// A connection is closed only when idle or aborted, so a normal transfer loses nothing.
func NewClient(tlsCfg *tls.Config) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dialer.DialContext(ctx, network, addr)
		if tc, ok := c.(*net.TCPConn); ok {
			if cerr := tc.SetLinger(0); cerr != nil {
				slog.Debug("set linger", "err", cerr)
			}
		}
		return c, err
	}
	tr.Proxy = nil // measure the direct path, never an environment proxy
	tr.TLSClientConfig = tlsCfg
	// pings share one keep-alive connection and a Target may allow a long ping interval;
	// the Target closes idle connections on its own schedule
	tr.IdleConnTimeout = 0
	tr.DisableCompression = true // never let transport ask for gzip
	tr.ForceAttemptHTTP2 = false
	// non-nil empty map disables HTTP/2 upgrade
	tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	// No redirects: the request must stay on the allowlisted host over mTLS (a redirect could
	// send the request elsewhere or downgrade to plain HTTP) and a redirect would skew the
	// measurement. The 3xx response is returned as is and fails the status check.
	return &http.Client{Transport: tr, CheckRedirect: noRedirect}
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
