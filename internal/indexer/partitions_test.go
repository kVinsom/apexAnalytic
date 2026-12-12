package indexer

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
)

type partitionSink struct{}

func (partitionSink) Bulk(_ context.Context, envs []event.Envelope) ([]elasticsearch.Result, error) {
	results := make([]elasticsearch.Result, len(envs))
	for i, e := range envs {
		if e.Event.Message == "fail" {
			results[i] = elasticsearch.Retry
		}
	}
	return results, nil
}
func TestPartitionProgressIndependent(t *testing.T) {
	a := record(100)
	b := record(105)
	c := record(200)
	c.Partition = 1
	var env event.Envelope
	if err := json.Unmarshal(b.Value, &env); err != nil {
		t.Fatal(err)
	}
	env.Event.Message = "fail"
	env = event.Wrap(env.Event, env.Received)
	b.Value, _ = json.Marshal(env)
	w := Worker{Sink: partitionSink{}, Metrics: &telemetry.Metrics{}}
	done, err := w.ProcessPartitions(context.Background(), []*kgo.Record{a, b, c})
	if err == nil || len(done) != 2 {
		t.Fatal(done, err)
	}
	found := map[int64]bool{}
	for _, r := range done {
		found[r.Offset] = true
	}
	if !found[100] || !found[200] || found[105] {
		t.Fatal("unsafe independent partition progress", found)
	}
}
func TestPollBudget(t *testing.T) {
	w := Worker{}
	if _, err := w.ProcessPartitions(context.Background(), make([]*kgo.Record, 129)); err == nil {
		t.Fatal("unbounded poll accepted")
	}
}
