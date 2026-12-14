package measurement

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// newTestMux mounts the Serve* handlers without sessions (tests of single functions).
func newTestMux(t testing.TB, payload []byte) *http.ServeMux {
	t.Helper()
	tg := NewTarget(payload, DefaultLimits())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /download", tg.ServeDownload)
	mux.HandleFunc("POST /upload", tg.ServeUpload)
	mux.HandleFunc("GET /ping", tg.ServePing)
	return mux
}

func testPayload(t testing.TB) []byte {
	t.Helper()
	p, err := NewRandomBuffer(64 * 1024)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestServePing(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	resp, err := getCtx(t.Context(), http.DefaultClient, srv.URL+"/ping")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestServeDownloadBadDuration(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	for _, q := range []string{"", "?duration=", "?duration=abc", "?duration=0s", "?duration=-1s", "?duration=31s", "?duration=1h"} {
		t.Run(q, func(t *testing.T) {
			resp, err := getCtx(t.Context(), http.DefaultClient, srv.URL+"/download"+q)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status %d, want 400", resp.StatusCode)
			}
		})
	}
}

// Download streams the payload repeatedly and stops after ~duration.
func TestServeDownloadStreamsPayload(t *testing.T) {
	payload := testPayload(t)
	srv := httptest.NewServer(newTestMux(t, payload))
	defer srv.Close()

	d := 300 * time.Millisecond
	start := time.Now()
	resp, err := getCtx(t.Context(), http.DefaultClient, srv.URL+"/download?duration="+d.String())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	// compare chunk by chunk instead of io.ReadAll: GBs on loopback would make the test slow
	chunk := make([]byte, len(payload))
	total := 0
	for {
		n, err := io.ReadFull(resp.Body, chunk)
		total += n
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			if !bytes.Equal(chunk[:n], payload[:n]) {
				t.Fatalf("last chunk at offset %d differs from payload", total-n)
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(chunk, payload) {
			t.Fatalf("chunk at offset %d differs from payload", total-n)
		}
	}
	elapsed := time.Since(start)

	if elapsed < d || elapsed > d+time.Second {
		t.Fatalf("elapsed %v, want about %v", elapsed, d)
	}
	if got := resp.Trailer.Get(SentBytesHeader); got != strconv.Itoa(total) {
		t.Fatalf("trailer %s = %q, want %d", SentBytesHeader, got, total)
	}
	if total < 2*len(payload) {
		t.Fatalf("got %d bytes, want payload repeated at least twice", total)
	}
}

func postUpload(t *testing.T, url string, body io.Reader) (int, uploadResult) {
	t.Helper()
	resp, err := postCtx(t.Context(), http.DefaultClient, url, "application/octet-stream", body)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r uploadResult
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
			t.Fatalf("bad json: %v", err)
		}
	}
	return resp.StatusCode, r
}

func TestServeUploadBadWarmup(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	for _, q := range []string{"?warmup=abc", "?warmup=-1s", "?warmup=31s"} {
		t.Run(q, func(t *testing.T) {
			status, _ := postUpload(t, srv.URL+"/upload"+q, strings.NewReader("x"))
			if status != http.StatusBadRequest {
				t.Fatalf("status %d, want 400", status)
			}
		})
	}
}

// Without warm-up the target reads the whole body and reports what it measured.
func TestServeUploadReportsReceived(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	body := &slowReader{chunk: 32 * 1024, chunks: 20, pause: 5 * time.Millisecond}
	status, r := postUpload(t, srv.URL+"/upload", body)
	if status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	if r.Bytes <= 0 || r.Bytes > body.total() {
		t.Fatalf("bytes %d, want 0 < bytes <= %d", r.Bytes, body.total())
	}
	if r.ElapsedNs <= 0 {
		t.Fatalf("elapsed_ns %d", r.ElapsedNs)
	}
}

// Bytes during warm-up are not counted.
func TestServeUploadWarmup(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	// 40 chunks x 10ms = ~400ms, warm-up 200ms -> roughly half counted
	body := &slowReader{chunk: 1024, chunks: 40, pause: 10 * time.Millisecond}
	status, r := postUpload(t, srv.URL+"/upload?warmup=200ms", body)
	if status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	if r.Bytes <= 0 || r.Bytes >= body.total()*3/4 {
		t.Fatalf("bytes %d of %d, expected warm-up part excluded", r.Bytes, body.total())
	}
	if el := time.Duration(r.ElapsedNs); el < 100*time.Millisecond || el > 350*time.Millisecond {
		t.Fatalf("elapsed %v, want about 200ms", el)
	}
}

func TestServeUploadEndsBeforeWarmup(t *testing.T) {
	srv := httptest.NewServer(newTestMux(t, testPayload(t)))
	defer srv.Close()
	status, r := postUpload(t, srv.URL+"/upload?warmup=5s", strings.NewReader(strings.Repeat("x", 1<<20)))
	if status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	if r.Bytes != 0 || r.ElapsedNs != 0 {
		t.Fatalf("got %+v, want zero", r)
	}
}

// slowReader returns `chunks` chunks of `chunk` bytes with a pause before each.
type slowReader struct {
	chunk, chunks, sent int
	pause               time.Duration
}

func (r *slowReader) total() int64 { return int64(r.chunk * r.chunks) }

func (r *slowReader) Read(p []byte) (int, error) {
	if r.sent >= r.chunks {
		return 0, io.EOF
	}
	time.Sleep(r.pause)
	n := min(len(p), r.chunk)
	clear(p[:n])
	if n == r.chunk {
		r.sent++
	}
	return n, nil
}

// A transfer that arrives while another one runs is refused with 429, and Run reports it as lease.
func TestTargetBusy(t *testing.T) {
	srv, tg := startTarget(t, testPayload(t), testLimits())
	tg.busy.Lock()
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}
	res, err := Run(t.Context(), NewClient(nil), cfg, testPayload(t), []Kind{KindDownload, KindUpload})
	tg.busy.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, sub := range res.Tests {
		wantStage(t, sub.Err, sub.Kind, StageLease)
	}
	_, _, err = Download(t.Context(), NewClient(nil), cfg)
	if err != nil {
		t.Fatalf("after the other transfer ended: %v", err)
	}
}
