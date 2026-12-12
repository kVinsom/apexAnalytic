package benchmarks

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

type scriptedTransport func(*http.Request) (*http.Response, error)

func (f scriptedTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(body []byte, status int) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}
}
func BenchmarkBEN12BulkClient(b *testing.B) {
	for _, n := range []int{1, 8, 32} {
		modes := []string{"create", "permanent", "duplicate-all", "duplicate-all-delayed", "conflict", "tampered", "split"}
		if n > 1 {
			modes = append(modes, "duplicate-count=1", "duplicate-count=4")
		}
		for _, mode := range modes {
			b.Run(fmt.Sprintf("records=%d/%s", n, mode), func(b *testing.B) {
				items := make([]event.Envelope, n)
				var docs []map[string]any
				results := make([]elasticsearch.Result, n)
				reply := make([]any, n)
				lookups := 0
				duplicates := 0
				switch mode {
				case "duplicate-count=1":
					duplicates = 1
				case "duplicate-count=4":
					duplicates = 4
				case "duplicate-all", "duplicate-all-delayed", "conflict", "tampered":
					duplicates = n
				}
				for i := range items {
					e := benchfixture.Event("application", 1024, 8)
					e.Event.ID = fmt.Sprint(i)
					items[i] = benchfixture.Envelope(b, e)
					status := 201
					results[i] = elasticsearch.Success
					if mode == "permanent" {
						status = 400
						results[i] = elasticsearch.Permanent
					}
					stored := items[i]
					if i < duplicates {
						status = 409
						results[i] = elasticsearch.Duplicate
						if mode == "conflict" {
							stored.Event.Message = "conflicting"
							stored = event.Wrap(stored.Event, stored.Received)
							results[i] = elasticsearch.Conflict
						}
						if mode == "tampered" {
							stored.Event.Message = "tampered"
							results[i] = elasticsearch.Conflict
						}
						docs = append(docs, map[string]any{"_id": items[i].ID, "_index": items[i].Index, "found": true, "_source": stored})
					}
					reply[i] = map[string]any{"create": map[string]any{"status": status, "error": map[string]string{"type": "mapper_parsing_exception"}}}
				}
				raw := benchfixture.JSON(b, map[string]any{"items": reply})
				lookup := benchfixture.JSON(b, map[string]any{"docs": docs})
				calls := 0
				c := elasticsearch.Client{URL: "http://scripted", HTTP: &http.Client{Transport: scriptedTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.URL.Path == "/_mget" {
						lookups++
						var request struct {
							Docs []map[string]string `json:"docs"`
						}
						if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Docs) != duplicates {
							return nil, fmt.Errorf("unexpected duplicate lookup request")
						}
						for i, d := range request.Docs {
							if d["_id"] != items[i].ID || d["_index"] != items[i].Index {
								return nil, fmt.Errorf("unexpected duplicate lookup identity")
							}
						}
						if mode == "duplicate-all-delayed" {
							time.Sleep(time.Millisecond)
						}
						return response(lookup, 200), nil
					}
					if mode == "split" {
						body, err := io.ReadAll(r.Body)
						if err != nil {
							return nil, err
						}
						count := bytes.Count(body, []byte(`"create"`))
						if count > 1 {
							return response(nil, 413), nil
						}
						return response([]byte(`{"items":[{"create":{"status":201}}]}`), 200), nil
					}
					return response(raw, 200), nil
				})}}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					got, err := c.Bulk(context.Background(), items)
					if err != nil || len(got) != n {
						b.Fatal(err)
					}
					for j, r := range got {
						if r != results[j] {
							b.Fatalf("result %d: %d want %d", j, r, results[j])
						}
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(calls)/float64(b.N*n), "HTTP-calls/event")
				b.ReportMetric(float64(lookups)/float64(b.N*n), "lookups/event")
				b.ReportMetric(float64(duplicates)/float64(n), "duplicates/event")
			})
		}
	}
}
