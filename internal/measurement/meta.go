package measurement

import (
	"context"
	"crypto/sha256"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"sync"
	"time"
)

// Meta describes where and when a subtest ran. It is filled also when the subtest fails,
// as far as it got (no connection -> zero addresses, no TLS response -> nil hash).
// It allows correlating a measurement with other traffic and detecting a changed target.
type Meta struct {
	StartedAt  time.Time  // wall clock, first request sent
	FinishedAt time.Time  // wall clock, last byte / error
	PeerAddr   netip.Addr // target IP of the connection used
	LocalAddr  netip.Addr // client IP of the connection used
	CertSHA256 []byte     // SHA-256 of the target leaf certificate (DER)
}

// metaRecorder collects Meta for one subtest. The trace callback can run on a transport
// goroutine, so access is guarded by a mutex.
type metaRecorder struct {
	mu   sync.Mutex
	meta Meta
	// how far the last connection attempt got, for the error stage
	dns, connect, tls, gotConn bool
	// the last request got a connection that was not reused (new dial, also after the
	// transport retried on a fresh connection)
	fresh bool
}

func newMetaRecorder() *metaRecorder {
	return &metaRecorder{meta: Meta{StartedAt: time.Now()}}
}

// trace returns ctx that records the addresses of every connection the request gets
// (new or reused keep-alive connection).
func (r *metaRecorder) trace(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		DNSStart:          func(httptrace.DNSStartInfo) { r.reached(&r.dns) },
		ConnectStart:      func(string, string) { r.reached(&r.connect) },
		TLSHandshakeStart: func() { r.reached(&r.tls) },
		GotConn: func(info httptrace.GotConnInfo) {
			peer, local := addrIP(info.Conn.RemoteAddr()), addrIP(info.Conn.LocalAddr())
			r.mu.Lock()
			r.meta.PeerAddr, r.meta.LocalAddr = peer, local
			r.gotConn = true
			if !info.Reused {
				r.fresh = true
			}
			r.mu.Unlock()
		},
	})
}

// resetConn forgets the connection steps of the previous request.
func (r *metaRecorder) resetConn() {
	r.mu.Lock()
	r.dns, r.connect, r.tls, r.gotConn, r.fresh = false, false, false, false, false
	r.mu.Unlock()
}

// newConn reports whether the request since the last resetConn used a new connection.
func (r *metaRecorder) newConn() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fresh
}

func (r *metaRecorder) reached(step *bool) {
	r.mu.Lock()
	*step = true
	r.mu.Unlock()
}

// connStage is the stage in which a failed client.Do stopped: the last connection step
// that was started, or request once a connection was obtained.
func (r *metaRecorder) connStage() Stage {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.gotConn:
		return StageRequest
	case r.tls:
		return StageTLS
	case r.connect:
		return StageConnect
	case r.dns:
		return StageDNS
	default:
		return StageConnect
	}
}

// response records the target certificate hash from a response.
func (r *metaRecorder) response(resp *http.Response) {
	if resp == nil || resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 {
		return
	}
	h := sha256.Sum256(resp.TLS.PeerCertificates[0].Raw)
	r.mu.Lock()
	r.meta.CertSHA256 = h[:]
	r.mu.Unlock()
}

// finish sets FinishedAt and returns a copy.
func (r *metaRecorder) finish() Meta {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.meta.FinishedAt = time.Now()
	return r.meta
}

func addrIP(a net.Addr) netip.Addr {
	if a == nil {
		return netip.Addr{}
	}
	ap, err := netip.ParseAddrPort(a.String())
	if err != nil {
		return netip.Addr{}
	}
	return ap.Addr().Unmap()
}
