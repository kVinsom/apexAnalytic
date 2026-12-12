package probe

import (
	"apexanalytic/internal/event"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// OPS-01 / R02: a stored fingerprint is a claim, not proof of content.
func TestSearchableRejectsCorruptEvidence(t *testing.T) {
	for _, mode := range []string{"valid", "tampered", "recomputed", "wrong-id", "wrong-index", "missing", "extra", "malformed", "http-error"} {
		t.Run(mode, func(t *testing.T) {
			expected := event.Wrap(Event("demo", "probe"), time.Now())
			stored := expected
			switch mode {
			case "tampered":
				stored.Event.Message = "corrupt behind unchanged fingerprint"
			case "recomputed":
				stored.Event.Message = "different"
				stored = event.Wrap(stored.Event, stored.Received)
			case "wrong-id":
				stored.ID = "unrelated"
			case "wrong-index":
				stored.Index = "unrelated"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "malformed" {
					_, _ = w.Write([]byte(`{`))
					return
				}
				if mode == "http-error" {
					w.WriteHeader(503)
					return
				}
				hits := []any{map[string]any{"_source": stored}}
				if mode == "missing" {
					hits = nil
				}
				if mode == "extra" {
					hits = append(hits, hits[0])
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := Searchable(ctx, srv.Client(), srv.URL, "", expected)
			if (err == nil) != (mode == "valid") {
				t.Fatalf("mode=%s err=%v", mode, err)
			}
		})
	}
}
