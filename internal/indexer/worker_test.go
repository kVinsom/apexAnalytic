package indexer

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"time"
)

type sink struct {
	calls  int
	failAt int
	result elasticsearch.Result
}

func (s *sink) Bulk(ctx context.Context, e []event.Envelope) ([]elasticsearch.Result, error) {
	results := make([]elasticsearch.Result, len(e))
	for i := range e {
		s.calls++
		results[i] = s.result
		if s.calls == s.failAt {
			results[i] = elasticsearch.Retry
		}
	}
	return results, nil
}

type publisher struct {
	err   error
	calls int
}

func (p *publisher) Publish(context.Context, string, []byte, []byte) error { p.calls++; return p.err }
func record(offset int64) *kgo.Record {
	e := event.Event{SchemaVersion: 1, Timestamp: time.Now().UTC(), SiteID: "demo"}
	e.Event.ID = "id"
	e.Event.Dataset = "app"
	e.Event.Created = e.Timestamp
	e.Service.Name = "svc"
	e.Host.ID = "host"
	e.Apex.LogType = "audit"
	e.Log.Level = "info"
	b, _ := json.Marshal(event.Wrap(e, time.Now()))
	return &kgo.Record{Topic: "events", Partition: 0, Offset: offset, Value: b}
}
func TestSafeDeliveredPrefixWithGaps(t *testing.T) {
	w := Worker{Sink: &sink{failAt: 2}, Publisher: &publisher{}, Metrics: &telemetry.Metrics{}}
	done, err := w.Process(context.Background(), []*kgo.Record{record(100), record(105), record(109)})
	if err == nil || len(done) != 1 || done[0].Offset != 100 {
		t.Fatal(done, err)
	}
}
func TestDLQMustConfirm(t *testing.T) {
	p := &publisher{err: errors.New("DLQ down")}
	w := Worker{Sink: &sink{result: elasticsearch.Permanent}, Publisher: p, Metrics: &telemetry.Metrics{}}
	done, err := w.Process(context.Background(), []*kgo.Record{record(4)})
	if err == nil || len(done) != 0 {
		t.Fatal("unsafe completion")
	}
	p.err = nil
	done, err = w.Process(context.Background(), []*kgo.Record{record(4)})
	if err != nil || len(done) != 1 || p.calls != 2 {
		t.Fatal(done, err)
	}
}
func TestCanceledWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := Worker{}
	done, err := w.Process(ctx, []*kgo.Record{record(2)})
	if err == nil || len(done) != 0 {
		t.Fatal("cancel ignored")
	}
}
