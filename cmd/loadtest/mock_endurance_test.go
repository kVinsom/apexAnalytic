//go:build benchmarkstorage

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"apexanalytic/internal/config"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/indexer"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/telemetry"
)

type mockBroker struct{ batches chan []ingest.Publication }

func (b mockBroker) PublishBatch(ctx context.Context, p []ingest.Publication) error {
	select {
	case b.batches <- p:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b mockBroker) Publish(context.Context, string, []byte, []byte) error {
	return errors.New("unexpected quarantine in the valid mock workload")
}

type mockIndex struct {
	mu      sync.RWMutex
	docs    map[[2]string]event.Envelope
	paused  atomic.Bool
	retries atomic.Int64
}

var errMockOutage = errors.New("injected mock storage outage")

func (s *mockIndex) Bulk(_ context.Context, envs []event.Envelope) ([]elasticsearch.Result, error) {
	if s.paused.Load() {
		s.retries.Add(1)
		return nil, errMockOutage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.docs)+len(envs) > 100_000 {
		return nil, errors.New("mock document limit exceeded")
	}
	results := make([]elasticsearch.Result, len(envs))
	for i, e := range envs {
		key := [2]string{e.Index, e.ID}
		if old, ok := s.docs[key]; ok {
			if old.Fingerprint == e.Fingerprint {
				results[i] = elasticsearch.Duplicate
			} else {
				results[i] = elasticsearch.Conflict
			}
			continue
		}
		s.docs[key] = e
		results[i] = elasticsearch.Success
	}
	return results, nil
}

func (s *mockIndex) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/_mget" {
		http.NotFound(w, r)
		return
	}
	type key struct {
		Index string `json:"_index"`
		ID    string `json:"_id"`
	}
	var req struct{ Docs []key }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil || len(req.Docs) > 128 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	type doc struct {
		key
		Found  bool           `json:"found"`
		Source event.Envelope `json:"_source"`
	}
	results := make([]doc, len(req.Docs))
	s.mu.RLock()
	for i, k := range req.Docs {
		e, ok := s.docs[[2]string{k.Index, k.ID}]
		results[i] = doc{key: k, Found: ok, Source: e}
	}
	s.mu.RUnlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"docs": results})
}

// TestMockPipelineEndurance drives the production generator, receiver, worker and
// reconciliation oracle over loopback. Broker acknowledgment and index storage
// are bounded in-memory simulations.
func TestMockPipelineEndurance(t *testing.T) {
	dir := os.Getenv("APEX_MOCK_ARTIFACTS")
	if dir == "" {
		t.Skip("requires a dedicated artifact directory")
	}
	runMockPipeline(t, dir, 15*time.Minute)
}

func TestMockPipelineSmoke(t *testing.T) {
	runMockPipeline(t, t.TempDir(), 5*time.Second)
}

func runMockPipeline(t *testing.T, dir string, duration time.Duration) {
	t.Helper()
	const token = "local-mock-endurance-token-only"
	t.Setenv("APEX_AGENT_TOKEN", token)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	broker := mockBroker{batches: make(chan []ingest.Publication, 32)}
	sink := &mockIndex{docs: make(map[[2]string]event.Envelope)}
	metrics := &telemetry.Metrics{}
	metrics.Ready.Store(true)
	cfg := config.Config{Agents: []config.Agent{{Site: "demo", Token: token}}, Topic: "events", Critical: "audit", DLQ: "dlq"}
	receiver := httptest.NewServer(ingest.New(cfg, broker, metrics))
	defer receiver.Close()
	search := httptest.NewServer(sink)
	defer search.Close()
	worker := indexer.Worker{Sink: sink, Publisher: broker, DLQ: cfg.DLQ, Metrics: &telemetry.Metrics{}}
	drained := make(chan error, 1)
	go func() {
		var offset int64
		for {
			select {
			case <-ctx.Done():
				drained <- nil
				return
			case batch := <-broker.batches:
				records := make([]*kgo.Record, len(batch))
				for i, p := range batch {
					records[i] = &kgo.Record{Topic: p.Topic, Key: p.Key, Value: p.Value, Offset: offset}
					offset++
				}
				for len(records) != 0 {
					done, err := worker.Process(ctx, records)
					records = records[len(done):]
					if err != nil {
						if ctx.Err() != nil {
							drained <- nil
							return
						}
						if !errors.Is(err, errMockOutage) {
							drained <- err
							return
						}
						time.Sleep(50 * time.Millisecond)
					}
				}
			}
		}
	}()
	type fault struct {
		At          time.Time
		RecoveredAt time.Time
		Retries     int64
	}
	faults := make(chan []fault, 1)
	go func() {
		start := time.Now()
		var observed []fault
		defer func() { faults <- observed }()
		for _, at := range []time.Duration{duration / 15, duration / 3, 2 * duration / 3} {
			timer := time.NewTimer(time.Until(start.Add(at)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			f := fault{At: time.Now().UTC()}
			before := sink.retries.Load()
			sink.paused.Store(true)
			timer.Reset(min(5*time.Second, duration/8))
			select {
			case <-ctx.Done():
				timer.Stop()
				sink.paused.Store(false)
				return
			case <-timer.C:
			}
			sink.paused.Store(false)
			f.RecoveredAt = time.Now().UTC()
			f.Retries = sink.retries.Load() - before
			observed = append(observed, f)
		}
	}()
	oldFlags, args := flag.CommandLine, os.Args
	defer func() { flag.CommandLine, os.Args = oldFlags, args }()
	flag.CommandLine = flag.NewFlagSet("mock-endurance", flag.ContinueOnError)
	reportPath := filepath.Join(dir, "mock-endurance.json")
	os.Args = []string{"mock-endurance", "-url", receiver.URL, "-es", search.URL, "-rate", "100", "-duration", duration.String(),
		"-ledger", filepath.Join(dir, "mock-accepted.ndjson"), "-report", reportPath, "-recovery-timeout", "1m"}
	err := runWithOutput(io.Discard)
	cancel()
	if workerErr := <-drained; workerErr != nil {
		t.Fatal(workerErr)
	}
	observed := <-faults
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var summary report
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.OfferedEPS < 95 || summary.P99Millis >= 2000 ||
		float64(summary.Rejected+summary.GeneratorDropped) > 0.001*float64(summary.Offered) {
		t.Fatalf("mock workload gate failed: %+v", summary)
	}
	if len(observed) != 3 {
		t.Fatal("missing mock outages", observed)
	}
	for _, f := range observed {
		if f.Retries == 0 {
			t.Fatal("storage pause did not reach worker", f)
		}
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	evidence := struct {
		Faults        []fault
		QueueCapacity int
		EndHeapBytes  uint64
		EndGoroutines int
	}{observed, cap(broker.batches), memory.HeapAlloc, runtime.NumGoroutine()}
	output, err := json.MarshalIndent(evidence, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "mock-observations.json"), output, 0600)
	}
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("mock endurance reconciled %d accepted events at %.2f offered events/s\n", summary.Accepted, summary.OfferedEPS)
}
