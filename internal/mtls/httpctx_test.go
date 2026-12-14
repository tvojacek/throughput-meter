package mtls

import (
	"context"
	"net/http"
)

// getCtx is c.Get with a context (noctx linter).
func getCtx(ctx context.Context, c *http.Client, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}
