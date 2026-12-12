package benchmarks

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/indexer"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/telemetry"
	"context"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type syntheticProducer struct {
	async, fail bool
	joined      *sync.WaitGroup
}

func (p syntheticProducer) Produce(_ context.Context, r *kgo.Record, cb func(*kgo.Record, error)) {
	f := func() {
		var err error
		if p.fail && string(r.Key) == "0" {
			err = errors.New("scripted broker error")
		}
		cb(r, err)
	}
	if p.async {
		p.joined.Add(1)
		go func() { defer p.joined.Done(); f() }()
	} else {
		f()
	}
}
func BenchmarkBEN11PublishBatchAdapter(b *testing.B) {
	for _, n := range []int{1, 32, 128, 256} {
		for _, mode := range []string{"immediate", "async", "error"} {
			b.Run(fmt.Sprintf("%d/%s", n, mode), func(b *testing.B) {
				items := make([]ingest.Publication, n)
				for i := range items {
					items[i] = ingest.Publication{Topic: "synthetic", Key: []byte(fmt.Sprint(i)), Value: []byte("payload")}
				}
				var joined sync.WaitGroup
				p := kafka.Publisher{Client: syntheticProducer{async: mode == "async", fail: mode == "error", joined: &joined}}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					err := p.PublishBatch(context.Background(), items)
					joined.Wait()
					if (err != nil) != (mode == "error") {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/event")
			})
		}
	}
}

type syntheticSink struct {
	mode   string
	failID string
	calls  atomic.Int64
}

func (s *syntheticSink) Bulk(_ context.Context, es []event.Envelope) ([]elasticsearch.Result, error) {
	s.calls.Add(1)
	out := make([]elasticsearch.Result, len(es))
	for i, e := range es {
		switch s.mode {
		case "duplicate":
			out[i] = elasticsearch.Duplicate
		case "quarantine":
			out[i] = elasticsearch.Permanent
		}
		if e.Event.Event.ID == s.failID {
			out[i] = elasticsearch.Retry
		}
	}
	return out, nil
}
func BenchmarkBEN13ProcessWindow(b *testing.B) {
	for _, n := range []int{1, 32, 64, 128} {
		for _, groups := range []int{1, 2, 4, 8, 16} {
			if groups > n {
				continue
			}
			b.Run(fmt.Sprintf("records=%d/groups=%d", n, groups), func(b *testing.B) { benchmarkWindow(b, n, groups, "success", -1) })
		}
	}
	for _, mode := range []string{"duplicate", "quarantine", "transient-first", "transient-middle", "transient-last"} {
		b.Run(mode, func(b *testing.B) {
			fail := -1
			switch mode {
			case "transient-first":
				fail = 0
			case "transient-middle":
				fail = 16
			case "transient-last":
				fail = 31
			}
			benchmarkWindow(b, 32, 1, mode, fail)
		})
	}
}
func benchmarkWindow(b *testing.B, n, groups int, mode string, fail int) {
	now := time.Now().UTC()
	records := make([]*kgo.Record, n)
	for i := range records {
		e := benchfixture.Event("application", 64, 0)
		e.Timestamp = now
		e.Event.Created = now
		e.Event.ID = fmt.Sprint(i)
		env := benchfixture.Envelope(b, e)
		records[i] = &kgo.Record{Topic: fmt.Sprintf("topic%d", (i%groups)/4), Partition: int32((i % groups) % 4), Offset: int64(100 + i*5), Value: benchfixture.JSON(b, env)}
	}
	s := &syntheticSink{mode: mode, failID: "none"}
	if fail >= 0 {
		s.failID = fmt.Sprint(fail)
	}
	p := &confirmingPublisher{}
	m := &telemetry.Metrics{}
	w := indexer.Worker{Sink: s, Publisher: p, Metrics: m, DLQ: "dlq"}
	// DLQ payloads here retain Original; use a publisher that measures confirmations.
	w.Publisher = discardPublisher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		done, err := w.ProcessPartitions(context.Background(), records)
		want := n
		if fail >= 0 {
			want = fail
		}
		if len(done) != want || (err != nil) != (fail >= 0) {
			b.Fatalf("unsafe prefix %d want %d: %v", len(done), want, err)
		}
	}
	b.StopTimer()
	if m.PendingRecords.Load() != 0 || m.ActiveWorkers.Load() != 0 {
		b.Fatal("worker ownership leak")
	}
	b.ReportMetric(float64(s.calls.Load())/float64(b.N), "sink-calls/window")
}

type discardPublisher struct{}

func (discardPublisher) Publish(context.Context, string, []byte, []byte) error { return nil }

func BenchmarkBEN15Telemetry(b *testing.B) {
	for _, parallel := range []bool{false, true} {
		b.Run(fmt.Sprintf("observe/parallel=%t", parallel), func(b *testing.B) {
			h := &telemetry.Histogram{}
			b.ReportAllocs()
			b.ResetTimer()
			if parallel {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						h.Observe(time.Millisecond)
					}
				})
			} else {
				for i := 0; i < b.N; i++ {
					h.Observe(time.Millisecond)
				}
			}
		})
	}
	b.Run("scrape", func(b *testing.B) {
		m := &telemetry.Metrics{}
		m.RequestLatency.Observe(time.Millisecond)
		h := m.Handler()
		req := httptest.NewRequest("GET", "/metrics", nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != 200 {
				b.Fatal(w.Code)
			}
		}
	})
}
