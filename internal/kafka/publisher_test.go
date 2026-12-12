package kafka

import (
	"apexanalytic/internal/ingest"
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"time"
)

type delayedProducer struct{ callbacks []func(*kgo.Record, error) }

func (p *delayedProducer) Produce(_ context.Context, _ *kgo.Record, cb func(*kgo.Record, error)) {
	p.callbacks = append(p.callbacks, cb)
}
func TestPublicationDeadlineAndLateCallbacks(t *testing.T) {
	p := &delayedProducer{}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := (Publisher{Client: p}).PublishBatch(ctx, []ingest.Publication{{Topic: "events"}, {Topic: "events"}})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatal("uncertain outcome escaped deadline", err)
	}
	completed := make(chan struct{})
	go func() {
		for _, cb := range p.callbacks {
			cb(nil, nil)
		}
		close(completed)
	}()
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("late callback blocked after caller left")
	}
}
