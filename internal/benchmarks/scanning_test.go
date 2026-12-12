package benchmarks

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/event"
	"apexanalytic/internal/oracle"
	"apexanalytic/internal/replay"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func BenchmarkBEN19ReplayLoad(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var raw bytes.Buffer
			now := time.Now().UTC()
			for i := 0; i < n; i++ {
				e := benchfixture.Event("application", 64, 0)
				e.Event.ID = fmt.Sprint(i)
				e.Timestamp = now
				e.Event.Created = now
				env := benchfixture.Envelope(b, e)
				if err := json.NewEncoder(&raw).Encode(event.DeadLetter{Version: 1, Original: &env}); err != nil {
					b.Fatal(err)
				}
			}
			path := filepath.Join(b.TempDir(), "manifest")
			if err := os.WriteFile(path, raw.Bytes(), 0600); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(raw.Len()))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := replay.Load(path, n, now)
				if err != nil || len(got) != n {
					b.Fatal(len(got), err)
				}
			}
		})
	}
}

func BenchmarkBEN20OracleScripted(b *testing.B) {
	for _, n := range []int{1, 127, 128, 129, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var raw bytes.Buffer
			sources := map[string]event.Envelope{}
			for i := 0; i < n; i++ {
				e := benchfixture.Event("application", 64, 0)
				e.Event.ID = fmt.Sprint(i)
				env := benchfixture.Envelope(b, e)
				sources[env.ID] = env
				if err := json.NewEncoder(&raw).Encode(oracle.Record{ID: env.ID, Index: env.Index, Fingerprint: env.Fingerprint}); err != nil {
					b.Fatal(err)
				}
			}
			path := filepath.Join(b.TempDir(), "ledger")
			if err := os.WriteFile(path, raw.Bytes(), 0600); err != nil {
				b.Fatal(err)
			}
			calls := 0
			c := &http.Client{Transport: scriptedTransport(func(r *http.Request) (*http.Response, error) {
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
				docs := []any{}
				for _, d := range req.Docs {
					env, ok := sources[d.ID]
					if !ok || env.Index != d.Index {
						return nil, fmt.Errorf("unexpected oracle request")
					}
					docs = append(docs, map[string]any{"_id": env.ID, "_index": env.Index, "found": true, "_source": env})
				}
				body, err := json.Marshal(map[string]any{"docs": docs})
				return response(body, 200), err
			})}
			b.ReportAllocs()
			b.SetBytes(int64(raw.Len()))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				got, err := oracle.Reconcile(ctx, c, "http://scripted", "", path)
				cancel()
				if err != nil || got != (oracle.Result{Expected: n, Indexed: n}) {
					b.Fatal(got, err)
				}
			}
			b.StopTimer()
			if calls != b.N*((n+127)/128) {
				b.Fatal("partial scan omitted")
			}
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "records/s")
		})
	}
}
