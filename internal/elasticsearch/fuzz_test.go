package elasticsearch

import (
	"apexanalytic/internal/event"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type responseTransport struct{ body string }

func (r responseTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(r.body)), Header: make(http.Header)}, nil
}
func FuzzBulkResponse(f *testing.F) {
	f.Add(`{"items":[{"create":{"status":201}}]}`)
	f.Add(`{"items":null}`)
	f.Fuzz(func(t *testing.T, body string) {
		if len(body) > 1<<20 {
			return
		}
		c := New("http://fixture", "")
		c.HTTP = &http.Client{Transport: responseTransport{body}}
		items, err := c.Bulk(context.Background(), []event.Envelope{envelope()})
		if err == nil && len(items) != 1 {
			t.Fatal("uncorrelated result")
		}
	})
}
