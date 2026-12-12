package benchmarks

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/config"
	"apexanalytic/internal/event"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/telemetry"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

type confirmingPublisher struct {
	calls atomic.Int64
	bad   atomic.Bool
}

func (p *confirmingPublisher) Publish(_ context.Context, topic string, key, value []byte) error {
	p.calls.Add(1)
	if topic == "dlq" {
		var d event.DeadLetter
		if json.Unmarshal(value, &d) != nil || d.RawHash == "" || d.Original != nil {
			p.bad.Store(true)
		}
	} else {
		var e event.Envelope
		if json.Unmarshal(value, &e) != nil || string(key) != e.ID {
			p.bad.Store(true)
		}
	}
	return nil
}
func request(h *ingest.Handler, body []byte, token, encoding string) int {
	r := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/x-ndjson")
	r.Header.Set("Content-Encoding", encoding)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}
func batch(b *testing.B, n, size int) []byte {
	b.Helper()
	var out bytes.Buffer
	kinds := []string{"access", "application", "frontend", "infrastructure", "security", "audit"}
	for i := 0; i < n; i++ {
		e := benchfixture.Event(kinds[i%6], size, 0)
		e.Event.ID = fmt.Sprint(i)
		out.Write(benchfixture.JSON(b, e))
		out.WriteByte('\n')
	}
	return out.Bytes()
}

func BenchmarkBEN09HandlerBatch(b *testing.B) {
	for _, n := range []int{1, 32, 128, 256} {
		for _, encoding := range []string{"plain", "gzip"} {
			b.Run(fmt.Sprintf("records=%d/%s", n, encoding), func(b *testing.B) {
				raw := batch(b, n, 64)
				wire := raw
				enc := ""
				if encoding == "gzip" {
					var out bytes.Buffer
					g := gzip.NewWriter(&out)
					if _, err := g.Write(raw); err != nil {
						b.Fatal(err)
					}
					if err := g.Close(); err != nil {
						b.Fatal(err)
					}
					wire = out.Bytes()
					enc = "gzip"
				}
				p := &confirmingPublisher{}
				m := &telemetry.Metrics{}
				m.Ready.Store(true)
				h := ingest.New(config.Config{Agents: []config.Agent{{Token: "bench-credential-32bytes", Site: "demo"}}, Topic: "normal", Critical: "audit", DLQ: "dlq"}, p, m)
				b.ReportAllocs()
				b.SetBytes(int64(len(raw)))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if code := request(h, wire, "bench-credential-32bytes", enc); code != 204 {
						b.Fatal(code)
					}
				}
				b.StopTimer()
				if p.bad.Load() || p.calls.Load() != int64(b.N*n) || m.RequestBytes.Load() != 0 || m.ActiveRequests.Load() != 0 {
					b.Fatal("disposition or admission witness")
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/event")
				b.ReportMetric(float64(len(wire)), "wire-B/request")
			})
		}
	}
	for _, mode := range []string{"malformed", "quarantine", "oversize"} {
		b.Run(mode, func(b *testing.B) {
			raw := []byte("bad")
			code := 400
			publications := 0
			if mode == "quarantine" {
				raw = []byte(`{"site_id":"demo","password":"secret-sentinel"}`)
				code = 204
				publications = 1
			}
			if mode == "oversize" {
				raw = bytes.Repeat([]byte("x"), (1<<20)+1)
				code = 413
			}
			p := &confirmingPublisher{}
			m := &telemetry.Metrics{}
			m.Ready.Store(true)
			h := ingest.New(config.Config{Agents: []config.Agent{{Token: "bench", Site: "demo"}}, DLQ: "dlq"}, p, m)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := request(h, raw, "bench", ""); got != code {
					b.Fatal(got)
				}
			}
			b.StopTimer()
			if p.calls.Load() != int64(b.N*publications) || p.bad.Load() {
				b.Fatal("rejection/quarantine witness")
			}
		})
	}
}

func BenchmarkBEN10Authentication(b *testing.B) {
	for _, n := range []int{1, 8, 32, 64} {
		for _, position := range []string{"first", "middle", "last", "miss"} {
			b.Run(fmt.Sprintf("credentials=%d/%s", n, position), func(b *testing.B) {
				cfg := config.Config{Topic: "normal", Critical: "audit", DLQ: "dlq"}
				for i := 0; i < n; i++ {
					cfg.Agents = append(cfg.Agents, config.Agent{Token: fmt.Sprintf("benchmark-credential-%04d", i), Site: "demo"})
				}
				pos := 0
				if position == "middle" {
					pos = n / 2
				}
				if position == "last" {
					pos = n - 1
				}
				token := cfg.Agents[pos].Token
				code := 204
				if position == "miss" {
					token = "unknown"
					code = 401
				}
				raw := batch(b, 1, 64)
				p := &confirmingPublisher{}
				m := &telemetry.Metrics{}
				m.Ready.Store(true)
				h := ingest.New(cfg, p, m)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if got := request(h, raw, token, ""); got != code {
						b.Fatal(got)
					}
				}
				b.StopTimer()
				want := int64(b.N)
				if code == 401 {
					want = 0
				}
				if p.calls.Load() != want {
					b.Fatal("authentication published unexpected count")
				}
			})
		}
	}
	for _, sites := range []int{1, 8} {
		b.Run(fmt.Sprintf("contention/rotating-credentials=%d", sites), func(b *testing.B) {
			cfg := config.Config{Topic: "normal"}
			for i := 0; i < sites; i++ {
				cfg.Agents = append(cfg.Agents, config.Agent{Token: fmt.Sprint(i), Site: "demo"})
			}
			// Tokens deliberately rotate within one site, preserving its shared quota.
			p := &confirmingPublisher{}
			m := &telemetry.Metrics{}
			m.Ready.Store(true)
			h := ingest.New(cfg, p, m)
			raw := batch(b, 1, 64)
			var accepted, rejected, bad, sequence atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					switch request(h, raw, fmt.Sprint(sequence.Add(1)%int64(sites)), "") {
					case 204:
						accepted.Add(1)
					case 429:
						rejected.Add(1)
					default:
						bad.Add(1)
					}
				}
			})
			b.StopTimer()
			if bad.Load() != 0 || accepted.Load()+rejected.Load() != int64(b.N) || p.calls.Load() != accepted.Load() || m.ActiveRequests.Load() != 0 || m.RequestBytes.Load() != 0 {
				b.Fatal("contention accounting")
			}
			b.ReportMetric(float64(accepted.Load())/b.Elapsed().Seconds(), "accepted-requests/s")
			b.ReportMetric(float64(rejected.Load())/b.Elapsed().Seconds(), "rejected-requests/s")
		})
	}
}

func BenchmarkBEN14Compression(b *testing.B) {
	for _, mode := range []string{"compressible", "stack", "low-compressibility"} {
		b.Run(mode, func(b *testing.B) {
			raw := batch(b, 32, 1024)
			if mode == "stack" {
				raw = bytes.ReplaceAll(raw, []byte(strings.Repeat("x", 1024)), []byte(strings.Repeat("frame/server.go:42 ", 50)))
			}
			if mode == "low-compressibility" {
				rng := rand.New(rand.NewSource(7112026))
				for i := range raw {
					if raw[i] == 'x' {
						raw[i] = byte('a' + rng.Intn(26))
					}
				}
			}
			var proof bytes.Buffer
			g := gzip.NewWriter(&proof)
			_, _ = g.Write(raw)
			if err := g.Close(); err != nil {
				b.Fatal(err)
			}
			r, err := gzip.NewReader(bytes.NewReader(proof.Bytes()))
			if err != nil {
				b.Fatal(err)
			}
			decoded, err := io.ReadAll(r)
			_ = r.Close()
			if err != nil || !bytes.Equal(raw, decoded) {
				b.Fatal("gzip round trip", err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var out bytes.Buffer
				g := gzip.NewWriter(&out)
				if _, err := g.Write(raw); err != nil {
					b.Fatal(err)
				}
				if err := g.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(len(raw))/float64(proof.Len()), "raw/wire-ratio")
		})
	}
}
