package ops

import (
	"apexanalytic/internal/event"
	"context"
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"time"
)

// OldestRetained samples the first retained record in each of the six provisioned
// DLQ partitions. History can include resolved failures, so its alert asks for
// reconciliation before expiry rather than claiming an unresolved incident count.
func OldestRetained(ctx context.Context, c *kgo.Client, topic string) (time.Duration, error) {
	return oldestRetained(ctx, topic, func(ctx context.Context, timestamp int64) ([]int64, error) {
		return listOffsets(ctx, c, topic, timestamp)
	}, func(ctx context.Context, p int32, offset int64) (*kgo.Record, error) {
		c.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: {p: kgo.NewOffset().At(offset)}})
		defer c.RemoveConsumePartitions(map[string][]int32{topic: {p}})
		window, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
		defer cancel()
		f := c.PollRecords(window, 1)
		if err := f.Err(); err != nil {
			return nil, err
		}
		for _, r := range f.Records() {
			if r.Topic == topic && r.Partition == p && r.Offset == offset {
				return r, nil
			}
		}
		return nil, fmt.Errorf("expected first retained offset %d unavailable", offset)
	})
}

const partitions = 6

func listOffsets(ctx context.Context, c *kgo.Client, topic string, timestamp int64) ([]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = topic
	for p := int32(0); p < partitions; p++ {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition, part.Timestamp = p, timestamp
		t.Partitions = append(t.Partitions, part)
	}
	req.Topics = []kmsg.ListOffsetsRequestTopic{t}
	offsets := make([]int64, partitions)
	var seen [partitions]bool
	for _, shard := range c.RequestSharded(ctx, req) {
		if shard.Err != nil {
			return nil, shard.Err
		}
		for _, responseTopic := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			if responseTopic.Topic != topic {
				return nil, fmt.Errorf("unexpected DLQ offsets topic %q", responseTopic.Topic)
			}
			for _, part := range responseTopic.Partitions {
				if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
					return nil, err
				}
				if part.Partition < 0 || part.Partition >= partitions || seen[part.Partition] || part.Offset < 0 {
					return nil, fmt.Errorf("invalid DLQ offsets response")
				}
				seen[part.Partition], offsets[part.Partition] = true, part.Offset
			}
		}
	}
	for p, ok := range seen {
		if !ok {
			return nil, fmt.Errorf("missing offset for DLQ partition %d", p)
		}
	}
	return offsets, nil
}

func oldestRetained(ctx context.Context, topic string, list func(context.Context, int64) ([]int64, error), fetch func(context.Context, int32, int64) (*kgo.Record, error)) (time.Duration, error) {
	start, err := list(ctx, -2)
	if err != nil {
		return 0, err
	}
	end, err := list(ctx, -1)
	if err != nil {
		return 0, err
	}
	oldest := time.Time{}
	for p, offset := range start {
		if offset == end[p] {
			continue // Both broker offsets confirm the partition was empty.
		}
		r, err := fetch(ctx, int32(p), offset)
		if err != nil {
			return 0, fmt.Errorf("%s partition %d: %w", topic, p, err)
		}
		var d event.DeadLetter
		if err := json.Unmarshal(r.Value, &d); err != nil || d.Failed.IsZero() {
			return 0, fmt.Errorf("missing failure timestamp at %s/%d/%d", topic, p, offset)
		}
		if oldest.IsZero() || d.Failed.Before(oldest) {
			oldest = d.Failed
		}
	}
	if oldest.IsZero() {
		return 0, nil
	}
	return max(0, time.Since(oldest)), nil
}
