package measurement

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// A redirect is not followed: X-Session must not reach another host.
func TestNewClientDoesNotFollowRedirects(t *testing.T) {
	var hit atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { hit.Store(true) }))
	defer other.Close()
	redir := httptest.NewServer(http.RedirectHandler(other.URL+"/download", http.StatusTemporaryRedirect))
	defer redir.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, redir.URL+"/download", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(SessionHeader, "secret")
	resp, err := NewClient(nil).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("status %d, want 307 returned as is", resp.StatusCode)
	}
	if hit.Load() {
		t.Fatal("redirect was followed")
	}
}
