//go:build benchmarkintegration

package integration

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/config"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/oracle"
	"apexanalytic/internal/outbox"
	"apexanalytic/internal/probe"
	"apexanalytic/internal/replay"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	_ "github.com/lib/pq"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func benchID() string { return fmt.Sprintf("b%x", time.Now().UnixNano()) }
func benchContext(b *testing.B) (context.Context, context.CancelFunc) {
	b.Helper()
	return context.WithTimeout(context.Background(), 2*time.Minute)
}
func requireBench(b *testing.B) {
	b.Helper()
	if os.Getenv("APEX_BENCHMARK_FIXTURE") != "owned-local" {
		b.Fatal("benchmark requires APEX_BENCHMARK_FIXTURE=owned-local after fixture ownership verification")
	}
	if b.N > 100 {
		b.Fatal("dependency benchmarks require explicit -benchtime=10x or less; maximum 100 iterations")
	}
}
func benchEvent(b *testing.B, id, dataset string) event.Envelope {
	b.Helper()
	e := benchfixture.Event("application", 1024, 8)
	now := time.Now().UTC()
	e.Timestamp = now
	e.Event.Created = now
	e.Event.ID = id
	e.Event.Dataset = dataset
	return benchfixture.Envelope(b, e)
}
func benchTopic(b *testing.B, rf int16) (*kgo.Client, string, []string) {
	b.Helper()
	requireBench(b)
	brokers := []string{"localhost:19092"}
	if rf == 3 {
		brokers = []string{"localhost:19093", "localhost:19094", "localhost:19095"}
	}
	c, err := kafka.New(config.Config{Brokers: brokers}, false)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(c.Close)
	topic := "apex.bench." + benchID()
	ctx, cancel := benchContext(b)
	defer cancel()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: rf}}
	res, err := c.Request(ctx, req)
	if err != nil {
		b.Fatal(err)
	}
	for _, t := range res.(*kmsg.CreateTopicsResponse).Topics {
		if t.ErrorCode != 0 {
			b.Fatal("topic creation", t.ErrorCode)
		}
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		req := kmsg.NewPtrDeleteTopicsRequest()
		req.TopicNames = []string{topic}
		if _, err := c.Request(ctx, req); err != nil {
			b.Error("owned topic cleanup", err)
		}
	})
	return c, topic, brokers
}
func verifyKafka(b *testing.B, brokers []string, topic string, want map[string]event.Envelope) {
	b.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := benchContext(b)
	defer cancel()
	seen := map[string]bool{}
	for len(seen) < len(want) && ctx.Err() == nil {
		f := c.PollRecords(ctx, 128)
		if err := f.Err(); err != nil {
			b.Fatal(err)
		}
		for _, r := range f.Records() {
			var e event.Envelope
			if err := json.Unmarshal(r.Value, &e); err != nil {
				b.Fatal(err)
			}
			w, ok := want[e.ID]
			if !ok || e.Validate() != nil || e.Fingerprint != w.Fingerprint || e.Index != w.Index {
				b.Fatal("broker content witness mismatch")
			}
			seen[e.ID] = true
		}
	}
	if len(seen) != len(want) {
		b.Fatal("broker reconciliation incomplete", len(seen), len(want))
	}
}

func BenchmarkBEN16KafkaConfirmed(b *testing.B) {
	for _, rf := range []int16{1, 3} {
		for _, n := range []int{1, 32, 128, 256} {
			b.Run(fmt.Sprintf("RF%d/records=%d", rf, n), func(b *testing.B) {
				c, topic, brokers := benchTopic(b, rf)
				all := make([][]ingest.Publication, b.N)
				want := map[string]event.Envelope{}
				for iteration := range all {
					for j := 0; j < n; j++ {
						env := benchEvent(b, fmt.Sprintf("%s-%d-%d", topic, iteration, j), "bench")
						want[env.ID] = env
						all[iteration] = append(all[iteration], ingest.Publication{Topic: topic, Key: []byte(env.ID), Value: benchfixture.JSON(b, env)})
					}
				}
				p := kafka.Publisher{Client: c}
				ctx, cancel := benchContext(b)
				defer cancel()
				warm := benchEvent(b, "warmup", "bench")
				want[warm.ID] = warm
				if err := p.Publish(ctx, topic, []byte(warm.ID), benchfixture.JSON(b, warm)); err != nil {
					b.Fatal("producer warmup", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := p.PublishBatch(ctx, all[i]); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				verifyKafka(b, brokers, topic, want)
				b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "confirmed-events/s")
			})
		}
	}
}

func benchES(b *testing.B) *elasticsearch.Client {
	b.Helper()
	requireBench(b)
	return elasticsearch.New("http://localhost:9200", "")
}
func deleteBenchIndex(b *testing.B, c *elasticsearch.Client, index string) {
	b.Helper()
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		r, _ := http.NewRequestWithContext(ctx, "DELETE", c.URL+"/"+index, nil)
		res, err := c.HTTP.Do(r)
		if err != nil {
			b.Error("owned index cleanup", err)
			return
		}
		res.Body.Close()
		if res.StatusCode != 200 && res.StatusCode != 404 {
			b.Error("owned index cleanup HTTP", res.StatusCode)
		}
	})
}
func verifyES(b *testing.B, c *elasticsearch.Client, envs []event.Envelope) {
	b.Helper()
	path := filepath.Join(b.TempDir(), "ledger")
	f, err := os.Create(path)
	if err != nil {
		b.Fatal(err)
	}
	for _, e := range envs {
		if err := json.NewEncoder(f).Encode(oracle.Record{ID: e.ID, Index: e.Index, Fingerprint: e.Fingerprint}); err != nil {
			b.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		b.Fatal(err)
	}
	ctx, cancel := benchContext(b)
	defer cancel()
	result, err := oracle.Reconcile(ctx, c.HTTP, c.URL, "", path)
	if err != nil || result.Indexed != len(envs) {
		b.Fatal(result, err)
	}
}
func BenchmarkBEN17Elasticsearch(b *testing.B) {
	for _, n := range []int{1, 8, 32} {
		for _, mode := range []string{"create", "duplicate", "conflict"} {
			b.Run(fmt.Sprintf("%s/records=%d", mode, n), func(b *testing.B) {
				c := benchES(b)
				dataset := benchID()
				all := make([][]event.Envelope, b.N)
				var originals []event.Envelope
				for i := range all {
					for j := 0; j < n; j++ {
						e := benchEvent(b, fmt.Sprintf("%d-%d", i, j), dataset)
						all[i] = append(all[i], e)
						originals = append(originals, e)
					}
				}
				deleteBenchIndex(b, c, all[0][0].Index)
				ctx, cancel := benchContext(b)
				defer cancel()
				warm := benchEvent(b, "warmup", dataset)
				if got, err := c.Bulk(ctx, []event.Envelope{warm}); err != nil || len(got) != 1 || got[0] != elasticsearch.Success {
					b.Fatal("index warmup", got, err)
				}
				if mode != "create" {
					for _, es := range all {
						if _, err := c.Bulk(ctx, es); err != nil {
							b.Fatal(err)
						}
					}
				}
				if mode == "conflict" {
					for i := range all {
						for j := range all[i] {
							e := all[i][j].Event
							e.Message = "conflicting immutable attempt"
							all[i][j] = event.Wrap(e, time.Now())
						}
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for _, es := range all {
					got, err := c.Bulk(ctx, es)
					if err != nil {
						b.Fatal(err)
					}
					want := elasticsearch.Success
					if mode == "duplicate" {
						want = elasticsearch.Duplicate
					}
					if mode == "conflict" {
						want = elasticsearch.Conflict
					}
					for _, r := range got {
						if r != want {
							b.Fatal("unexpected bulk disposition", r, want)
						}
					}
				}
				b.StopTimer()
				verifyES(b, c, originals)
				b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "events/s")
			})
		}
	}
}

func benchDB(b *testing.B) *sql.DB {
	b.Helper()
	requireBench(b)
	port := 15432
	if raw := os.Getenv("APEX_FIXTURE_POSTGRES_PORT"); raw != "" {
		configured, err := strconv.Atoi(raw)
		if err != nil || configured < 1024 || configured > 65535 {
			b.Fatal("APEX_FIXTURE_POSTGRES_PORT must be a local TCP port in 1024..65535")
		}
		port = configured
	}
	dsn := fmt.Sprintf("postgres://apex_fixture:fixture-only-local-password@localhost:%d/apex_fixture?sslmode=disable", port)
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		b.Fatal(err)
	}
	schema := "bench_" + benchID()
	ctx, cancel := benchContext(b)
	defer cancel()
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		b.Fatal(err)
	}
	db, err := sql.Open("postgres", dsn+"&search_path="+schema)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			b.Error("owned DB schema cleanup", err)
		}
		admin.Close()
	})
	if _, err := db.ExecContext(ctx, outbox.Schema); err != nil {
		b.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE business(id text PRIMARY KEY)"); err != nil {
		b.Fatal(err)
	}
	return db
}
func auditEvent(b *testing.B, id string) event.Event {
	e := benchEvent(b, id, "bench").Event
	e.Apex.LogType = "audit"
	e.Attributes = map[string]any{"actor": "bench", "action": "write", "target": id, "result": "success", "transaction_id": id}
	return e
}
func BenchmarkBEN18Outbox(b *testing.B) {
	for _, retained := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("enqueue-commit/retained=%d", retained), func(b *testing.B) {
			db := benchDB(b)
			ctx, cancel := benchContext(b)
			defer cancel()
			if _, err := db.ExecContext(ctx, `INSERT INTO audit_outbox(id,entity_id,sequence,payload,delivered_at) SELECT 'old-'||g,'old-'||g,1,'{}'::jsonb,now() FROM generate_series(1,$1) g`, retained); err != nil {
				b.Fatal(err)
			}
			es := make([]event.Event, b.N)
			for i := range es {
				es[i] = auditEvent(b, fmt.Sprint(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for _, e := range es {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, "INSERT INTO business(id) VALUES($1)", e.Event.ID); err != nil {
					tx.Rollback()
					b.Fatal(err)
				}
				if err := outbox.Enqueue(ctx, tx, e, e.Event.ID, 1); err != nil {
					tx.Rollback()
					b.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			var rows int
			if err := db.QueryRowContext(ctx, "SELECT count(*) FROM business b JOIN audit_outbox o ON b.id=o.id").Scan(&rows); err != nil || rows != b.N {
				b.Fatal("transaction witness", rows, err)
			}
		})
	}
	for _, retained := range []int{100, 10000, 100000} {
		for _, pending := range []bool{false, true} {
			b.Run(fmt.Sprintf("claim/retained=%d/pending=%t", retained, pending), func(b *testing.B) {
				db := benchDB(b)
				ctx, cancel := benchContext(b)
				defer cancel()
				if _, err := db.ExecContext(ctx, `INSERT INTO audit_outbox(id,entity_id,sequence,payload,delivered_at)
SELECT 'old-'||g,'old-'||g,1,'{}'::jsonb,now() FROM generate_series(1,$1) g`, retained); err != nil {
					b.Fatal(err)
				}
				e := auditEvent(b, "pending")
				raw := benchfixture.JSON(b, e)
				store := outbox.Store{DB: db}
				deliver := func(_ context.Context, got event.Event) error {
					if !pending || got.Event.ID != e.Event.ID {
						return fmt.Errorf("unexpected claimed event %q", got.Event.ID)
					}
					return nil
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if pending {
						b.StopTimer()
						if _, err := db.ExecContext(ctx, `INSERT INTO audit_outbox(id,entity_id,sequence,payload)
VALUES('pending','pending',1,$1) ON CONFLICT(id) DO UPDATE SET delivered_at=NULL`, string(raw)); err != nil {
							b.Fatal(err)
						}
						b.StartTimer()
					}
					n, err := store.Relay(ctx, "bench", 100, deliver)
					if err != nil || (n == 1) != pending || n > 1 {
						b.Fatal(n, err)
					}
				}
			})
		}
	}
	b.Run("relay-central-confirmation", func(b *testing.B) {
		db := benchDB(b)
		ctx, cancel := benchContext(b)
		defer cancel()
		prefix := benchID()
		var expected []event.Envelope
		for i := 0; i < b.N; i++ {
			e := auditEvent(b, prefix+fmt.Sprint(i))
			expected = append(expected, event.Wrap(e, time.Now()))
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			if err := outbox.Enqueue(ctx, tx, e, e.Event.ID, 1); err != nil {
				tx.Rollback()
				b.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
		s := outbox.Store{DB: db}
		client := &http.Client{Timeout: 30 * time.Second}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			n, err := s.Relay(ctx, fmt.Sprintf("bench-owner-%d", i), 1, func(ctx context.Context, e event.Event) error {
				return probe.Send(ctx, client, "http://localhost:8080", os.Getenv("APEX_AGENT_TOKEN"), []event.Event{e})
			})
			if err != nil || n != 1 {
				b.Fatal(n, err)
			}
		}
		b.StopTimer()
		var n int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM audit_outbox WHERE delivered_at IS NOT NULL").Scan(&n); err != nil || n != b.N {
			b.Fatal("relay accounting", n, err)
		}
		verifyES(b, benchES(b), expected)
	})
}

func BenchmarkBEN19ReplayApply(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		for _, mode := range []string{"fresh", "confirmed-skip"} {
			b.Run(fmt.Sprintf("%s/records=%d", mode, n), func(b *testing.B) {
				c, topic, brokers := benchTopic(b, 1)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
				defer cancel()
				entries := make([]event.DeadLetter, n)
				want := map[string]event.Envelope{}
				for i := range entries {
					e := benchEvent(b, fmt.Sprint(i), "bench")
					entries[i] = event.DeadLetter{Version: 1, Original: &e}
					want[e.ID] = e
				}
				p := kafka.Publisher{Client: c}
				dir := b.TempDir()
				options := make([]replay.Options, b.N)
				for i := range options {
					options[i] = replay.Options{Operation: benchID(), Ledger: filepath.Join(dir, fmt.Sprintf("ledger-%d", i)), Topic: topic, Critical: topic, Interval: 10 * time.Millisecond}
					if mode == "confirmed-skip" {
						if _, err := replay.Apply(ctx, p, entries, options[i]); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for _, o := range options {
					got, err := replay.Apply(ctx, p, entries, o)
					if err != nil || got != n {
						b.Fatal(got, err)
					}
				}
				b.StopTimer()
				verifyKafka(b, brokers, topic, want)
			})
		}
	}
}

func BenchmarkBEN20OracleRealES(b *testing.B) {
	for _, n := range []int{1, 127, 128, 129, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c := benchES(b)
			dataset := benchID()
			envs := make([]event.Envelope, n)
			path := filepath.Join(b.TempDir(), "ledger")
			f, err := os.Create(path)
			if err != nil {
				b.Fatal(err)
			}
			for i := range envs {
				envs[i] = benchEvent(b, fmt.Sprint(i), dataset)
				if err := json.NewEncoder(f).Encode(oracle.Record{ID: envs[i].ID, Index: envs[i].Index, Fingerprint: envs[i].Fingerprint}); err != nil {
					b.Fatal(err)
				}
			}
			f.Close()
			deleteBenchIndex(b, c, envs[0].Index)
			ctx, cancel := benchContext(b)
			defer cancel()
			for start := 0; start < n; start += 32 {
				if _, err := c.Bulk(ctx, envs[start:min(start+32, n)]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := oracle.Reconcile(ctx, c.HTTP, c.URL, "", path)
				if err != nil || result != (oracle.Result{Expected: n, Indexed: n}) {
					b.Fatal(result, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "records/s")
		})
	}
}
