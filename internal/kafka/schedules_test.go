package kafka

import (
	"apexanalytic/internal/ingest"
	"context"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"time"
)

type callbackCall struct {
	record  *kgo.Record
	confirm func(*kgo.Record, error)
}
type scheduledProducer struct{ calls chan callbackCall }

func (p scheduledProducer) Produce(_ context.Context, r *kgo.Record, cb func(*kgo.Record, error)) {
	p.calls <- callbackCall{r, cb}
}

// API-06: explicit gates explore out-of-order confirmations without sleeps.
func TestPublicationCallbackSchedules(t *testing.T) {
	for _, n := range []int{1, 256, 257} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/fail=%t", n, fail), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				p := scheduledProducer{make(chan callbackCall, 257)}
				items := make([]ingest.Publication, n)
				for i := range items {
					items[i] = ingest.Publication{Topic: "events", Key: []byte(fmt.Sprint(i)), Value: []byte("payload")}
				}
				done := make(chan error, 1)
				go func() { done <- (Publisher{Client: p}).PublishBatch(ctx, items) }()
				if n > 256 {
					select {
					case err := <-done:
						if err == nil || len(p.calls) != 0 {
							t.Fatal("oversized batch produced", err)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					return
				}
				calls := make([]callbackCall, n)
				for i := range calls {
					select {
					case calls[i] = <-p.calls:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					if string(calls[i].record.Key) != fmt.Sprint(i) {
						t.Fatal("wrong record")
					}
				}
				sentinel := errors.New("broker failed")
				for i := n - 1; i > 0; i-- {
					if fail && i == n-1 {
						calls[i].confirm(nil, sentinel)
					} else {
						calls[i].confirm(nil, nil)
					}
				}
				select {
				case err := <-done:
					t.Fatalf("returned before final confirmation: %v", err)
				default:
				}
				if fail && n == 1 {
					calls[0].confirm(nil, sentinel)
				} else {
					calls[0].confirm(nil, nil)
				}
				select {
				case err := <-done:
					if fail && !errors.Is(err, sentinel) || !fail && err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			})
		}
	}
}
