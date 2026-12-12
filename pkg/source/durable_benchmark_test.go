//go:build benchmarkstorage

package source

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/event"
	"bufio"
	"bytes"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func BenchmarkBEN07LoggerWriteDurable(b *testing.B) {
	for _, size := range []int{64, 1024, 32768} {
		for _, parallel := range []bool{false, true} {
			b.Run(fmt.Sprintf("bytes=%d/parallel=%t", size, parallel), func(b *testing.B) {
				if b.N > 1000 {
					b.Fatal("durable benchmark requires -benchtime=100x or less (1000-record cap)")
				}
				path := filepath.Join(b.TempDir(), "events")
				l, err := Open(path, "demo", "bench", "host", "bench")
				if err != nil {
					b.Fatal(err)
				}
				defer l.Close()
				in := Input{ID: "immutable", Kind: "application", Level: "info", Occurred: benchfixture.Now, Created: benchfixture.Now, Message: strings.Repeat("x", size)}
				var failed atomic.Bool
				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()
				if parallel {
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							if id, err := l.Write(in); err != nil || id != in.ID {
								failed.Store(true)
							}
						}
					})
				} else {
					for i := 0; i < b.N; i++ {
						if id, err := l.Write(in); err != nil || id != in.ID {
							failed.Store(true)
						}
					}
				}
				b.StopTimer()
				if err := l.Close(); err != nil {
					b.Fatal(err)
				}
				if failed.Load() {
					b.Fatal("durable write failed")
				}
				f, err := os.Open(path)
				if err != nil {
					b.Fatal(err)
				}
				defer f.Close()
				s := bufio.NewScanner(f)
				s.Buffer(make([]byte, 4096), 65537)
				count := 0
				for s.Scan() {
					e, err := event.Parse(s.Bytes())
					if err != nil || e.Event.ID != in.ID || e.Message != in.Message {
						b.Fatal("persisted content", err)
					}
					count++
				}
				if s.Err() != nil || count != b.N {
					b.Fatal("persisted count", count, s.Err())
				}
			})
		}
	}
}

func BenchmarkBEN08FrontendDurable(b *testing.B) {
	for _, mode := range []string{"persist", "malformed", "rate-limited"} {
		b.Run(mode, func(b *testing.B) {
			if b.N > 10 {
				b.Fatal("frontend requires -benchtime=10x (real ten-token burst)")
			}
			path := filepath.Join(b.TempDir(), "events")
			l, err := Open(path, "demo", "bench", "host", "bench")
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			h := l.FrontendHandler("https://bench")
			raw := []byte(`{"ID":"browser-1","Kind":"error","Timestamp":"2026-11-17T12:00:00Z","Release":"bench","Message":"hello"}`)
			code := 204
			if mode == "malformed" {
				raw = append(raw, []byte(" trailing")...)
				code = 400
			}
			call := func() int {
				r := httptest.NewRequest("POST", "/", bytes.NewReader(raw))
				r.Header.Set("Origin", "https://bench")
				r.Header.Set("X-Apex-Telemetry", "1")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				return w.Code
			}
			if mode == "rate-limited" {
				for i := 0; i < 10; i++ {
					if got := call(); got != 204 {
						b.Fatal(got)
					}
				}
				code = 429
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := call(); got != code {
					b.Fatalf("status %d, expected %d", got, code)
				}
			}
			b.StopTimer()
			data, err := os.ReadFile(path)
			if err != nil {
				b.Fatal(err)
			}
			count := bytes.Count(data, []byte("\n"))
			want := b.N
			if mode == "malformed" {
				want = 0
			}
			if mode == "rate-limited" {
				want = 10
			}
			if count != want {
				b.Fatal("frontend persisted count", count, want)
			}
		})
	}
}
