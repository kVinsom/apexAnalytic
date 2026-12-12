//go:build benchmarkstorage

package main

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/event"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// BEN-23 is generator-only: the controlled endpoint retains at most 50k valid
// envelopes and answers mget from those exact contents, without claiming ES IO.
func BenchmarkBEN23GeneratorFixture(b *testing.B) {
	for _, batch := range []int{1, 32, 128} {
		for _, workers := range []int{1, 4, 16} {
			b.Run(fmt.Sprintf("batch=%d/workers=%d", batch, workers), func(b *testing.B) {
				if b.N != 1 {
					b.Fatal("generator fixture requires -benchtime=1x")
				}
				var mu sync.Mutex
				stored := map[string]event.Envelope{}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/_mget" {
						var req struct {
							Docs []struct {
								ID    string `json:"_id"`
								Index string `json:"_index"`
							}
						}
						if json.NewDecoder(r.Body).Decode(&req) != nil {
							w.WriteHeader(400)
							return
						}
						docs := []any{}
						mu.Lock()
						defer mu.Unlock()
						for _, d := range req.Docs {
							e, ok := stored[d.ID]
							docs = append(docs, map[string]any{"_id": d.ID, "_index": d.Index, "found": ok, "_source": e})
						}
						_ = json.NewEncoder(w).Encode(map[string]any{"docs": docs})
						return
					}
					var reader io.Reader = r.Body
					if r.Header.Get("Content-Encoding") == "gzip" {
						gz, err := gzip.NewReader(r.Body)
						if err != nil {
							w.WriteHeader(400)
							return
						}
						defer gz.Close()
						reader = gz
					}
					raw, err := io.ReadAll(io.LimitReader(reader, (1<<20)+1))
					if err != nil || len(raw) > 1<<20 {
						w.WriteHeader(413)
						return
					}
					for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
						e, err := event.Parse(line)
						if err != nil {
							w.WriteHeader(400)
							return
						}
						env := event.Wrap(e, benchfixture.Now)
						mu.Lock()
						if len(stored) >= 50000 {
							mu.Unlock()
							w.WriteHeader(503)
							return
						}
						stored[env.ID] = env
						mu.Unlock()
					}
					w.WriteHeader(204)
				}))
				defer server.Close()
				oldFlags, oldArgs := flag.CommandLine, os.Args
				defer func() { flag.CommandLine, os.Args = oldFlags, oldArgs }()
				flag.CommandLine = flag.NewFlagSet("generator-bench", flag.ContinueOnError)
				dir := b.TempDir()
				reportPath := filepath.Join(dir, "report.json")
				os.Args = []string{"generator-bench", "-url", server.URL, "-es", server.URL, "-rate", "20000", "-duration", "2s", "-batch", fmt.Sprint(batch), "-workers", fmt.Sprint(workers), "-ledger", filepath.Join(dir, "accepted.ndjson"), "-report", reportPath}
				b.ResetTimer()
				err := runWithOutput(io.Discard)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				raw, err := os.ReadFile(reportPath)
				if err != nil {
					b.Fatal(err)
				}
				var r report
				if err := json.Unmarshal(raw, &r); err != nil {
					b.Fatal(err)
				}
				if err := r.validateMeasurement(); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(r.OfferedEPS, "actual-offered-events/s")
				b.ReportMetric(20000-r.OfferedEPS, "scheduler-deficit-events/s")
				b.ReportMetric(float64(r.GeneratorDropped), "generator-dropped-events")
			})
		}
	}
}
