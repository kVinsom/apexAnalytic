package indexer

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"math/rand"
	"testing"
	"time"
)

type outcomeSink map[string]elasticsearch.Result

func (s outcomeSink) Bulk(_ context.Context, es []event.Envelope) ([]elasticsearch.Result, error) {
	out := make([]elasticsearch.Result, len(es))
	for i, e := range es {
		out[i] = s[e.Event.Event.ID]
	}
	return out, nil
}

type outcomeDLQ map[int64]bool

func (p outcomeDLQ) Publish(_ context.Context, _ string, _, b []byte) error {
	var d event.DeadLetter
	if err := json.Unmarshal(b, &d); err != nil {
		return err
	}
	if p[d.Offset] {
		return errors.New("unconfirmed DLQ")
	}
	return nil
}

// IDX-01 / IDX-06: the model walks delivered order, never numeric continuity.
func TestCompletedPrefixesMatchIndependentModel(t *testing.T) {
	const seed int64 = 7112026
	rng := rand.New(rand.NewSource(seed))
	for scenario := 0; scenario < 150; scenario++ {
		t.Run(fmt.Sprint(scenario), func(t *testing.T) {
			var records []*kgo.Record
			outcomes := outcomeSink{}
			failedDLQ := outcomeDLQ{}
			want := map[*kgo.Record]bool{}
			for group := 0; group < 6; group++ {
				blocked := false
				offset := int64(100 + group*100)
				for j := 0; j < 1+rng.Intn(8); j++ {
					offset += int64(1 + rng.Intn(8))
					r := record(offset)
					r.Topic = fmt.Sprintf("topic-%d", group/3)
					r.Partition = int32(group % 3)
					var e event.Envelope
					if err := json.Unmarshal(r.Value, &e); err != nil {
						t.Fatal(err)
					}
					e.Event.Event.ID = fmt.Sprintf("%d-%d", group, j)
					e = event.Wrap(e.Event, e.Received)
					r.Value, _ = json.Marshal(e)
					outcome := rng.Intn(6)
					switch outcome {
					case 0:
						outcomes[e.Event.Event.ID] = elasticsearch.Success
					case 1:
						outcomes[e.Event.Event.ID] = elasticsearch.Duplicate
					case 2:
						outcomes[e.Event.Event.ID] = elasticsearch.Permanent
					case 3:
						outcomes[e.Event.Event.ID] = elasticsearch.Retry
					case 4:
						outcomes[e.Event.Event.ID] = elasticsearch.Permanent
						failedDLQ[offset] = true
					case 5:
						r.Value = []byte(`{"password":"secret-sentinel"}`)
					}
					terminal := outcome != 3 && outcome != 4
					if !blocked && terminal {
						want[r] = true
					} else {
						blocked = true
					}
					records = append(records, r)
				}
			}
			metrics := &telemetry.Metrics{}
			w := Worker{Sink: outcomes, Publisher: failedDLQ, Metrics: metrics}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			got, err := w.ProcessPartitions(ctx, records)
			if (err != nil) != (len(want) != len(records)) {
				t.Fatalf("seed=%d err=%v", seed, err)
			}
			seen := map[*kgo.Record]bool{}
			for _, r := range got {
				if !want[r] || seen[r] {
					t.Fatalf("seed=%d unsafe or repeated completion %s/%d/%d", seed, r.Topic, r.Partition, r.Offset)
				}
				seen[r] = true
			}
			if len(seen) != len(want) {
				t.Fatalf("seed=%d completed=%d want=%d", seed, len(seen), len(want))
			}
			if metrics.PendingRecords.Load() != 0 || metrics.ActiveWorkers.Load() != 0 {
				t.Fatal("worker gauges leaked")
			}
		})
	}
}
