package indexer

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"sync/atomic"
	"testing"
	"time"
)

type budgetSink struct {
	started      chan struct{}
	active, peak atomic.Int64
}

func (s *budgetSink) Bulk(ctx context.Context, _ []event.Envelope) ([]elasticsearch.Result, error) {
	active := s.active.Add(1)
	defer s.active.Add(-1)
	for old := s.peak.Load(); active > old; old = s.peak.Load() {
		if s.peak.CompareAndSwap(old, active) {
			break
		}
	}
	s.started <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

// IDX-03: cancellation joins all active and queued work and clears both gauges.
func TestWorkerBudgetAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sink := &budgetSink{started: make(chan struct{}, 16)}
	m := &telemetry.Metrics{}
	records := make([]*kgo.Record, 12)
	for i := range records {
		records[i] = record(int64(i))
		records[i].Partition = int32(i)
	}
	type result struct {
		done []*kgo.Record
		err  error
	}
	finished := make(chan result, 1)
	joined := false
	go func() {
		done, err := (Worker{Sink: sink, Metrics: m}).ProcessPartitions(ctx, records)
		finished <- result{done, err}
	}()
	t.Cleanup(func() {
		cancel()
		if joined {
			return
		}
		select {
		case <-finished:
		case <-time.After(time.Second):
			t.Error("worker owner did not join")
		}
	})
	for i := 0; i < 4; i++ {
		select {
		case <-sink.started:
		case <-ctx.Done():
			t.Fatal("workers did not reach milestone")
		}
	}
	if sink.active.Load() != 4 || m.ActiveWorkers.Load() != 4 || m.PendingRecords.Load() != 12 {
		t.Fatal("worker budget not observed")
	}
	cancel()
	select {
	case r := <-finished:
		joined = true
		if len(r.done) != 0 || r.err == nil {
			t.Fatal("canceled work completed")
		}
	case <-time.After(time.Second):
		t.Fatal("workers ignored cancellation")
	}
	if sink.peak.Load() > 4 || sink.active.Load() != 0 || m.ActiveWorkers.Load() != 0 || m.PendingRecords.Load() != 0 {
		t.Fatal("worker budget or cleanup violation")
	}
}

type chunkSink struct{ sizes, counts []int }

func (s *chunkSink) Bulk(_ context.Context, es []event.Envelope) ([]elasticsearch.Result, error) {
	n := 0
	for _, e := range es {
		b, _ := json.Marshal(e)
		n += len(b)
	}
	s.sizes = append(s.sizes, n)
	s.counts = append(s.counts, len(es))
	return make([]elasticsearch.Result, len(es)), nil
}
func TestChunkRecordAndByteBudgets(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprint(large), func(t *testing.T) {
			records := make([]*kgo.Record, 70)
			for i := range records {
				r := record(int64(i))
				if large {
					var e event.Envelope
					if err := json.Unmarshal(r.Value, &e); err != nil {
						t.Fatal(err)
					}
					e.Event.Message = string(make([]byte, 10000))
					e = event.Wrap(e.Event, e.Received)
					r.Value, _ = json.Marshal(e)
				}
				records[i] = r
			}
			sink := &chunkSink{}
			done, err := (Worker{Sink: sink, Metrics: &telemetry.Metrics{}}).Process(context.Background(), records)
			if err != nil || len(done) != 70 {
				t.Fatal(len(done), err)
			}
			for i, n := range sink.counts {
				if n > 32 || sink.sizes[i] > 1<<20 {
					t.Fatal("chunk bound exceeded", n, sink.sizes[i])
				}
			}
			if !large && len(sink.counts) != 3 {
				t.Fatal("missing partial chunk", sink.counts)
			}
		})
	}
}
