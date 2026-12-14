package measurement

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
)

// Stage of a subtest in which an error happened ("Phase" is the Event phase).
type Stage string

const (
	StageConfig   Stage = "config"   // invalid RunConfig / payload, nothing was sent
	StageDNS      Stage = "dns"      // resolving the target host
	StageConnect  Stage = "connect"  // TCP connect
	StageTLS      Stage = "tls"      // TLS handshake (certificates, mTLS)
	StageRequest  Stage = "request"  // request sent, waiting for the response head; non-200 status
	StageWarmup   Stage = "warmup"   // transferring the body before the warm-up ended
	StageMeasure  Stage = "measure"  // transferring the body after the warm-up (measured part)
	StageResponse Stage = "response" // reading the upload result from the Target
	StagePing     Stage = "ping"     // a timed latency sample (connection already open)
	StageLease    Stage = "lease"    // no Target session (busy, plan refused) or it ended (410, 423)
)

// StageError tells in which subtest and stage an error happened. Error() gives
// "download: measure (3.88 GB received): unexpected EOF"; Unwrap keeps errors.Is working
// (e.g. context.Canceled for an interrupted subtest).
type StageError struct {
	Kind   Kind
	Stage  Stage
	Detail string // optional, e.g. bytes transferred so far or the sample number
	Err    error
}

func (e *StageError) Error() string {
	s := string(e.Kind) + ": " + string(e.Stage)
	if e.Detail != "" {
		s += " (" + e.Detail + ")"
	}
	return s + ": " + e.Err.Error()
}

func (e *StageError) Unwrap() error { return e.Err }

// stageErr wraps err. A *url.Error from http.Client is unwrapped: its `Get "https://…":`
// prefix only repeats what the kind already says.
func stageErr(k Kind, p Stage, detail string, err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	// TLS 1.3: the server checks the client certificate after the client finished its
	// handshake, so a rejection arrives as an alert on the first read of the response.
	if p == StageRequest && isTLSErr(err) {
		p = StageTLS
	}
	return &StageError{Kind: k, Stage: p, Detail: detail, Err: err}
}

// statusErr is a non-200 response. 410 and 423 mean the session is gone or not ours.
func statusErr(k Kind, code int, status string) error {
	stage := StageRequest
	if code == http.StatusGone || code == http.StatusLocked {
		stage = StageLease
	}
	return &StageError{Kind: k, Stage: stage, Err: fmt.Errorf("status %s", statusText(code, status))}
}

func statusText(code int, status string) string {
	if status != "" {
		return status // "429 Too Many Requests"
	}
	return fmt.Sprint(code)
}

// formatBytes is a short decimal size for error details: 512 B, 3.88 GB.
func formatBytes(n int64) string {
	const unit = 1000
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", float64(n)/float64(div), "kMGTPE"[exp])
}

func isTLSErr(err error) bool {
	// crypto/tls reports a received alert as net.OpError{Op: "remote error"}
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Op == "remote error" {
		return true
	}
	if _, ok := errors.AsType[tls.AlertError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	return false
}
