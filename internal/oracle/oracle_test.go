package oracle

import (
	"apexanalytic/internal/event"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// HAR-01: freeze witnesses independently of Wrap and the production hash helper.
func witness(t *testing.T, n int) event.Envelope {
	t.Helper()
	raw := fmt.Sprintf(`{"schema_version":1,"@timestamp":"2026-11-17T00:00:00Z","site_id":"demo","service":{"name":"web"},"host":{"id":"host"},"event":{"id":"id-%d","created":"2026-11-17T00:00:00Z","dataset":"app"},"apex":{"log_type":"application"},"log":{"level":"info"},"message":"original"}`, n)
	var e event.Event
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatal(err)
	}
	hash := func(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
	return event.Envelope{Version: 1, Event: e, ID: hash([]byte(fmt.Sprintf(`["demo","app","id-%d"]`, n))), Fingerprint: hash([]byte(raw)), Index: "apex-v1-app-2026.11.17", Received: time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)}
}
func ledger(t *testing.T, envs []event.Envelope) string {
	t.Helper()
	var b bytes.Buffer
	for _, e := range envs {
		if err := json.NewEncoder(&b).Encode(Record{e.ID, e.Index, e.Fingerprint}); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "ledger.ndjson")
	if err := os.WriteFile(path, b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func TestReconciliationChunkBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 129, 256, 257} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			envs := make([]event.Envelope, n)
			for i := range envs {
				envs[i] = witness(t, i)
			}
			path := ledger(t, envs)
			position, calls := 0, 0
			client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				var req struct {
					Docs []struct {
						ID    string `json:"_id"`
						Index string `json:"_index"`
					}
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					return nil, err
				}
				if r.Method != "POST" || r.URL.Path != "/_mget" || r.Header.Get("Authorization") != "ApiKey fixture-key" || len(req.Docs) != min(128, n-position) {
					return nil, fmt.Errorf("unexpected request at %d: %+v", position, req)
				}
				docs := []any{}
				for _, d := range req.Docs {
					e := envs[position]
					position++
					if d.ID != e.ID || d.Index != e.Index {
						return nil, fmt.Errorf("wrong requested identity")
					}
					docs = append(docs, map[string]any{"_id": e.ID, "_index": e.Index, "found": true, "_source": e})
				}
				body, err := json.Marshal(map[string]any{"docs": docs})
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body)), Header: make(http.Header)}, nil
			})}
			result, err := Reconcile(context.Background(), client, "http://fixture", "fixture-key", path)
			if err != nil || result != (Result{Expected: n, Indexed: n}) || position != n || calls != (n+127)/128 {
				t.Fatalf("result=%+v position=%d calls=%d err=%v", result, position, calls, err)
			}
		})
	}
}
func TestReconciliationAdversarialResponses(t *testing.T) {
	for _, mode := range []string{"valid", "missing", "extra", "wrong-id", "wrong-index", "missing-source", "tampered", "recomputed", "malformed", "http-error"} {
		t.Run(mode, func(t *testing.T) {
			e := witness(t, 0)
			path := ledger(t, []event.Envelope{e})
			stored := e
			if mode == "tampered" || mode == "recomputed" {
				stored.Event.Message = "corrupted"
			}
			if mode == "recomputed" {
				stored = event.Wrap(stored.Event, stored.Received)
			}
			doc := map[string]any{"_id": e.ID, "_index": e.Index, "found": true, "_source": stored}
			switch mode {
			case "missing":
				doc["found"] = false
			case "wrong-id":
				doc["_id"] = "other"
			case "wrong-index":
				doc["_index"] = "other"
			case "missing-source":
				delete(doc, "_source")
			}
			docs := []any{doc}
			if mode == "extra" {
				docs = append(docs, doc)
			}
			b, _ := json.Marshal(map[string]any{"docs": docs})
			if mode == "malformed" {
				b = []byte(`{"docs":`)
			}
			status := 200
			if mode == "http-error" {
				status = 503
			}
			client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(b)), Header: make(http.Header)}, nil
			})}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			result, err := Reconcile(ctx, client, "http://fixture", "", path)
			if mode == "valid" {
				if err != nil || result.Indexed != 1 {
					t.Fatal(result, err)
				}
				return
			}
			if err == nil || result.Indexed != 0 {
				t.Fatalf("false verification: %+v err=%v", result, err)
			}
			if mode == "missing" && result.Pending != 1 {
				t.Fatal(result)
			}
		})
	}
}
func TestReconciliationRejectsMalformedLedger(t *testing.T) {
	for _, raw := range []string{`{`, "{\"ID\":", strings.Repeat("x", 4097)} {
		path := filepath.Join(t.TempDir(), "ledger")
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, fmt.Errorf("malformed ledger reached HTTP") })}
		if _, err := Reconcile(context.Background(), client, "http://fixture", "", path); err == nil {
			t.Fatal("corrupt ledger passed")
		}
	}
}
