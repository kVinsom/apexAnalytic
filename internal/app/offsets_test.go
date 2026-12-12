package app

import (
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"reflect"
	"testing"
)

type recordingOffsets struct {
	err     error
	commits []*kgo.Record
	seeks   map[string]map[int32]kgo.EpochOffset
}

func (c *recordingOffsets) CommitRecords(_ context.Context, done ...*kgo.Record) error {
	c.commits = append(c.commits, done...)
	return c.err
}

func (c *recordingOffsets) SetOffsets(offsets map[string]map[int32]kgo.EpochOffset) {
	c.seeks = offsets
}

func TestWindowRetryKeepsHealthyPartitionProgress(t *testing.T) {
	a := &kgo.Record{Topic: "events", Partition: 0, Offset: 5, LeaderEpoch: 1}
	b := &kgo.Record{Topic: "events", Partition: 0, Offset: 9, LeaderEpoch: 2}
	blocked := errors.New("blocked item")
	for offset := int64(30); offset < 33; offset++ {
		healthy := &kgo.Record{Topic: "audit", Partition: 0, Offset: offset}
		records, done := []*kgo.Record{a, healthy, b}, []*kgo.Record{a, healthy}
		if offset > 30 {
			records, done = []*kgo.Record{healthy, b}, []*kgo.Record{healthy}
		}
		client := &recordingOffsets{}
		if err := settleWindow(t.Context(), client, records, done, blocked); !errors.Is(err, blocked) {
			t.Fatal(err)
		}
		want := map[string]map[int32]kgo.EpochOffset{"events": {0: {Offset: 9, Epoch: 2}}}
		if !reflect.DeepEqual(client.seeks, want) || !reflect.DeepEqual(client.commits, done) {
			t.Fatal(client.seeks, client.commits)
		}
	}
	client := &recordingOffsets{err: errors.New("commit uncertain")}
	e := &kgo.Record{Topic: "audit", Partition: 0, Offset: 32}
	if err := settleWindow(t.Context(), client, []*kgo.Record{b, e}, []*kgo.Record{e}, blocked); !errors.Is(err, client.err) || !errors.Is(err, blocked) {
		t.Fatal(err)
	}
	if len(client.seeks) != 2 || client.seeks["audit"][0].Offset != e.Offset || client.seeks["events"][0].Offset != b.Offset {
		t.Fatal("uncertain commit did not preserve replay", client.seeks)
	}
}
