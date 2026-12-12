//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"testing"
	"time"
)

func TestRealRebalanceDefersOwnershipUntilWindowCompletes(t *testing.T) {
	faultEnv(t)
	id := probe.Event("demo", "id").Event.ID
	topic := "apex.rebalance." + id
	group := "apex-rebalance-" + id
	producer := manualProducer(t)
	createTopic(t, producer, topic, 2)
	revoked := make(chan struct{}, 8)
	opts := []kgo.Opt{kgo.SeedBrokers("localhost:19092"), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.Balancers(kgo.RangeBalancer()), kgo.RebalanceTimeout(20 * time.Second), kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
		if len(partitions[topic]) > 0 {
			revoked <- struct{}{}
		}
	})}
	a, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer a.CloseAllowingRebalance()
	e := event.Wrap(probe.Event("demo", "rebalance"), time.Now())
	raw, _ := json.Marshal(e)
	if err := (kafka.Publisher{Client: producer}).Publish(context.Background(), topic, nil, raw); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	var fetched []*kgo.Record
	for len(fetched) == 0 && ctx.Err() == nil {
		fetched = a.PollRecords(ctx, 128).Records()
	}
	if len(fetched) == 0 {
		t.Fatal("initial assignment never delivered")
	}
	b, err := kgo.NewClient(kgo.SeedBrokers("localhost:19092"), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.Balancers(kgo.RangeBalancer()))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	preparing := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{group}
		res, err := producer.Request(ctx, req)
		if err == nil {
			for _, g := range res.(*kmsg.DescribeGroupsResponse).Groups {
				if g.State == "PreparingRebalance" {
					preparing = true
				}
			}
		}
		if preparing {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !preparing {
		t.Fatal("rebalance timing not reached")
	}
	select {
	case <-revoked:
		t.Fatal("ownership revoked during blocked work window")
	default:
	}
	if err = a.CommitRecords(ctx, fetched...); err != nil {
		t.Fatal("completed owned prefix could not commit", err)
	}
	a.AllowRebalance()
	select {
	case <-revoked:
	case <-ctx.Done():
		t.Fatal("revocation never released")
	}
	window, end := context.WithTimeout(ctx, 3*time.Second)
	_ = b.PollRecords(window, 1)
	end()
	t.Log("commit completed before ownership release; rebalance occurred only after joined work window")
}
