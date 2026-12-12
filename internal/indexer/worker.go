package indexer

import (
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/telemetry"
	"context"
	"encoding/json"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"sync"
	"time"
)

type Sink interface {
	Bulk(context.Context, []event.Envelope) ([]elasticsearch.Result, error)
}
type Worker struct {
	Sink      Sink
	Publisher ingest.Publisher
	DLQ       string
	Metrics   *telemetry.Metrics
}

// ProcessPartitions owns a fixed worker pool until all windows finish. It never
// schedules two batches for one partition concurrently. The caller retains
// rebalance ownership while joining workers and committing their safe prefixes.
func (w Worker) ProcessPartitions(ctx context.Context, records []*kgo.Record) ([]*kgo.Record, error) {
	if len(records) > 128 {
		return nil, errors.New("poll exceeds record budget")
	}
	w.Metrics.PendingRecords.Add(int64(len(records)))
	defer w.Metrics.PendingRecords.Add(-int64(len(records)))
	type key struct {
		topic     string
		partition int32
	}
	groups := map[key][]*kgo.Record{}
	for _, r := range records {
		k := key{r.Topic, r.Partition}
		groups[k] = append(groups[k], r)
	}
	jobs := make(chan []*kgo.Record, len(groups))
	type result struct {
		done []*kgo.Record
		err  error
	}
	results := make(chan result, len(groups))
	for _, group := range groups {
		jobs <- group
	}
	close(jobs)
	var wg sync.WaitGroup
	for i := 0; i < min(4, len(groups)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for group := range jobs {
				w.Metrics.ActiveWorkers.Add(1)
				done, err := w.Process(ctx, group)
				w.Metrics.ActiveWorkers.Add(-1)
				results <- result{done, err}
			}
		}()
	}
	wg.Wait()
	close(results)
	var done []*kgo.Record
	var errs []error
	for r := range results {
		done = append(done, r.done...)
		if r.err != nil {
			errs = append(errs, r.err)
		}
	}
	return done, errors.Join(errs...)
}

// Process owns bounded batches and completes only the delivered prefix. Later
// successes beyond an unresolved item are harmless when the next owner replays.
func (w Worker) Process(ctx context.Context, records []*kgo.Record) ([]*kgo.Record, error) {
	done := make([]*kgo.Record, 0, len(records))
	for start := 0; start < len(records); {
		if ctx.Err() != nil {
			return done, ctx.Err()
		}
		end := start
		size := 0
		for end < len(records) && end-start < 32 {
			n := len(records[end].Value)
			if end > start && size+n > 1<<20 {
				break
			}
			size += n
			end++
		}
		envs := make([]event.Envelope, end-start)
		reasons := make([]string, end-start)
		indices := make([]int, 0, end-start)
		valid := make([]event.Envelope, 0, end-start)
		for j, r := range records[start:end] {
			env := &envs[j]
			if len(r.Value) > event.MaxStoredBytes || json.Unmarshal(r.Value, env) != nil || env.Validate() != nil {
				reasons[j] = "invalid_stored_envelope"
			} else if !env.Timely(time.Now()) {
				reasons[j] = "outside_retention_window"
			} else {
				indices = append(indices, j)
				valid = append(valid, *env)
			}
		}
		if len(valid) > 0 {
			start := time.Now()
			results, err := w.Sink.Bulk(ctx, valid)
			w.Metrics.BulkLatency.Observe(time.Since(start))
			if err != nil {
				return done, err
			}
			if len(results) != len(valid) {
				return done, errors.New("invalid result cardinality")
			}
			for k, result := range results {
				j := indices[k]
				switch result {
				case elasticsearch.Success:
					w.Metrics.Indexed.Add(1)
				case elasticsearch.Duplicate:
					w.Metrics.Duplicates.Add(1)
				case elasticsearch.Permanent:
					reasons[j] = "permanent_mapping_error"
				case elasticsearch.Conflict:
					w.Metrics.Conflicts.Add(1)
					reasons[j] = "identity_content_conflict"
				default:
					reasons[j] = "transient_bulk_item"
				}
			}
		}
		for j, r := range records[start:end] {
			reason := reasons[j]
			if reason == "transient_bulk_item" {
				return done, errors.New(reason)
			}
			if reason != "" {
				env := envs[j]
				d := event.DeadLetter{Version: 1, SourceSite: env.Event.SiteID, Reason: reason, Failed: time.Now().UTC(), Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, ReplayCount: env.ReplayCount}
				if reason == "invalid_stored_envelope" {
					d.RawHash = event.Hash(r.Value)
				} else {
					d.Original = &env
				}
				b, _ := json.Marshal(d)
				if err := w.Publisher.Publish(ctx, w.DLQ, []byte(env.ID), b); err != nil {
					return done, err
				}
				w.Metrics.Quarantined.Add(1)
			}
			done = append(done, r)
		}
		start = end
	}
	return done, nil
}
