//go:build integration

package integration

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/indexer"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/probe"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"net/http"
	"testing"
	"time"
)

func direct(t *testing.T, topic string, start kgo.Offset) *kgo.Client {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers("localhost:19092"), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: start}}), kgo.FetchMaxWait(100*time.Millisecond), kgo.FetchMaxBytes(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}
func manualProducer(t *testing.T, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	options := []kgo.Opt{kgo.SeedBrokers("localhost:19092"), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordPartitioner(kgo.ManualPartitioner())}
	options = append(options, opts...)
	c, err := kgo.NewClient(options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}
func find(t *testing.T, c *kgo.Client, id string) *kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		f := c.PollRecords(ctx, 128)
		for _, r := range f.Records() {
			var env event.Envelope
			if json.Unmarshal(r.Value, &env) == nil && env.ID == id {
				return r
			}
		}
	}
	t.Fatal("target identity not delivered by Kafka")
	return nil
}
func createTopic(t *testing.T, c *kgo.Client, topic string, partitions int32) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: partitions, ReplicationFactor: 1}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	response, err := c.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range response.(*kmsg.CreateTopicsResponse).Topics {
		if topic.ErrorCode != 0 {
			t.Fatal("create topic", topic.ErrorCode)
		}
	}
}
func TestRealDLQFailureConflictAndExpiredRouting(t *testing.T) {
	_, es, _ := faultEnv(t)
	producer := manualProducer(t)
	p := kafka.Publisher{Client: producer}
	e := probe.Event("demo", "map_"+probe.Event("demo", "id").Event.ID)
	envelope := event.Wrap(e, time.Now())
	esRequest(t, "PUT", "/"+envelope.Index, map[string]any{"mappings": map[string]any{"properties": map[string]any{"event": map[string]any{"properties": map[string]any{"message": map[string]string{"type": "long"}}}}}})
	reader := direct(t, "apex.events.v1", kgo.NewOffset().AtEnd())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_ = reader.PollRecords(ctx, 1)
	cancel()
	b, _ := json.Marshal(envelope)
	if err := p.Publish(context.Background(), "apex.events.v1", []byte(envelope.ID), b); err != nil {
		t.Fatal(err)
	}
	r := find(t, reader, envelope.ID)
	metrics := &telemetry.Metrics{}
	w := indexer.Worker{Sink: elasticsearch.New(es, ""), Publisher: p, DLQ: "apex.absent." + e.Event.ID, Metrics: metrics}
	window, end := context.WithTimeout(context.Background(), 5*time.Second)
	done, err := w.Process(window, []*kgo.Record{r})
	end()
	if err == nil || len(done) != 0 {
		t.Fatal("failed real DLQ falsely completed record")
	}
	reader.SetOffsets(map[string]map[int32]kgo.EpochOffset{r.Topic: {r.Partition: {Epoch: r.LeaderEpoch, Offset: r.Offset}}})
	replayed := find(t, reader, envelope.ID)
	if replayed.Offset != r.Offset || event.Hash(replayed.Value) != event.Hash(r.Value) {
		t.Fatal("unfinished record not retained")
	}
	w.DLQ = "apex.dlq.v1"
	done, err = w.Process(context.Background(), []*kgo.Record{r})
	if err != nil || len(done) != 1 {
		t.Fatal("confirmed quarantine failed", err)
	}
	dlqReader := direct(t, "apex.dlq.v1", kgo.NewOffset().AtStart())
	window, end = context.WithTimeout(context.Background(), 10*time.Second)
	defer end()
	found := false
	for !found && window.Err() == nil {
		f := dlqReader.PollRecords(window, 128)
		for _, record := range f.Records() {
			var d event.DeadLetter
			if json.Unmarshal(record.Value, &d) == nil && d.Original != nil && d.Original.ID == envelope.ID {
				found = d.Reason == "permanent_mapping_error" && d.Offset == r.Offset
			}
		}
	}
	if !found {
		t.Fatal("quarantine identity/location missing")
	}
	valid := probe.Event("demo", "contentconflict")
	original := event.Wrap(valid, time.Now())
	sink := elasticsearch.New(es, "")
	if _, err := sink.Bulk(context.Background(), []event.Envelope{original}); err != nil {
		t.Fatal(err)
	}
	valid.Message = "different immutable content"
	conflict := event.Wrap(valid, time.Now())
	w.Sink = sink
	raw, _ := json.Marshal(conflict)
	if done, err = w.Process(context.Background(), []*kgo.Record{{Topic: "apex.events.v1", Partition: 0, Offset: 987654, Value: raw}}); err != nil || len(done) != 1 || metrics.Conflicts.Load() != 1 {
		t.Fatal("real content conflict not quarantined", err)
	}
	res, err := sink.Bulk(context.Background(), []event.Envelope{original})
	if err != nil || res[0] != elasticsearch.Duplicate {
		t.Fatal("conflict overwrote original")
	}
	old := probe.Event("demo", "expired")
	old.Timestamp = time.Now().Add(-31 * 24 * time.Hour).UTC()
	oldEnvelope := event.Wrap(old, time.Now())
	raw, _ = json.Marshal(oldEnvelope)
	done, err = w.Process(context.Background(), []*kgo.Record{{Topic: "apex.events.v1", Partition: 0, Offset: 987655, Value: raw}})
	if err != nil || len(done) != 1 {
		t.Fatal(err)
	}
	response, err := http.Head(es + "/" + oldEnvelope.Index)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 404 {
		t.Fatal("expired index resurrected")
	}
}
func TestRealDeliveredOffsetGap(t *testing.T) {
	_, es, _ := faultEnv(t)
	id := probe.Event("demo", "id").Event.ID
	topic := "apex.gaps." + id
	producer := manualProducer(t, kgo.TransactionalID("apex-gap-"+id))
	createTopic(t, producer, topic, 1)
	if err := producer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	first := event.Wrap(probe.Event("demo", "gaps"), time.Now())
	b, _ := json.Marshal(first)
	p := kafka.Publisher{Client: producer}
	if err := p.Publish(context.Background(), topic, nil, b); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	plain := manualProducer(t)
	second := event.Wrap(probe.Event("demo", "gaps"), time.Now())
	b, _ = json.Marshal(second)
	if err := (kafka.Publisher{Client: plain}).Publish(ctx, topic, nil, b); err != nil {
		t.Fatal(err)
	}
	reader := direct(t, topic, kgo.NewOffset().AtStart())
	a := find(t, reader, first.ID)
	reader.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: a.LeaderEpoch, Offset: a.Offset + 1}}})
	z := find(t, reader, second.ID)
	if z.Offset <= a.Offset+1 {
		t.Fatal("control-record offset gap not exercised", a.Offset, z.Offset)
	}
	w := indexer.Worker{Sink: elasticsearch.New(es, ""), Publisher: p, DLQ: "apex.dlq.v1", Metrics: &telemetry.Metrics{}}
	done, err := w.Process(ctx, []*kgo.Record{a, z})
	if err != nil || len(done) != 2 {
		t.Fatal("actual delivered gap blocked safe progress", err)
	}
	t.Logf("delivered offsets %d -> %d; control offset is not a missing event", a.Offset, z.Offset)
}
