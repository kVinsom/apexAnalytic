//go:build integration

package integration

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/event"
	"apexanalytic/internal/indexer"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/probe"
	"apexanalytic/internal/telemetry"
	"bytes"
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func faultEnv(t *testing.T) (string, string, string) {
	t.Helper()
	if os.Getenv("APEX_FAULT_TESTS") != "1" {
		t.Skip("set APEX_FAULT_TESTS=1 for isolated Compose fault tests")
	}
	return envDefault("RECEIVER_URL", "http://localhost:8080"), envDefault("ES_URL", "http://localhost:9200"), envDefault("APEX_AGENT_TOKEN", "local-integration-credential-32-bytes")
}
func envDefault(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func compose(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.Command("docker", append([]string{"compose", "--project-directory", ".."}, args...)...)
	cmd.Env = append(os.Environ(), `AGENTS_JSON=[{"token":"`+envDefault("APEX_AGENT_TOKEN", "local-integration-credential-32-bytes")+`","site":"demo"}]`, `APEX_AGENT_TOKEN=`+envDefault("APEX_AGENT_TOKEN", "local-integration-credential-32-bytes"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("compose %v: %v\n%s", args, err, out)
	}
}
func send(t *testing.T, receiver, token string, events []event.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if err := probe.Send(ctx, &http.Client{Timeout: 35 * time.Second}, receiver, token, events); err != nil {
		t.Fatal(err)
	}
}
func reconcile(t *testing.T, es string, events []event.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pending := map[string]event.Envelope{}
	for _, e := range events {
		w := event.Wrap(e, time.Now())
		pending[w.ID] = w
	}
	client := &http.Client{Timeout: 5 * time.Second}
	for len(pending) > 0 && ctx.Err() == nil {
		for id, e := range pending {
			r, _ := http.NewRequestWithContext(ctx, "GET", es+"/"+e.Index+"/_doc/"+id, nil)
			res, err := client.Do(r)
			if err != nil {
				continue
			}
			var doc struct {
				Source event.Envelope `json:"_source"`
			}
			_ = json.NewDecoder(io.LimitReader(res.Body, 128<<10)).Decode(&doc)
			_ = res.Body.Close()
			if res.StatusCode == 200 {
				if doc.Source.Fingerprint != e.Fingerprint || doc.Source.Validate() != nil {
					t.Fatalf("corrupt payload %s", id)
				}
				delete(pending, id)
			}
		}
		if len(pending) > 0 {
			time.Sleep(250 * time.Millisecond)
		}
	}
	if len(pending) > 0 {
		t.Fatalf("unreconciled acknowledged identities: %d", len(pending))
	}
}
func esRequest(t *testing.T, method, path string, body any) []byte {
	t.Helper()
	b, _ := json.Marshal(body)
	var input io.Reader
	if body != nil {
		input = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, envDefault("ES_URL", "http://localhost:9200")+path, input)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 60 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if res.StatusCode >= 300 {
		t.Fatalf("ES %s %s: %s", method, path, raw)
	}
	return raw
}
func TestFaultLostResponseAndReceiverCrash(t *testing.T) {
	receiver, es, token := faultEnv(t)
	e := probe.Event("demo", "faults")
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequest("POST", receiver+"/v1/events", r.Body)
		req.Header = r.Header.Clone()
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, "upstream", 503)
			return
		}
		_ = res.Body.Close()
		if res.StatusCode != 204 {
			http.Error(w, "not confirmed", 503)
			return
		}
		compose(t, "kill", "-s", "SIGKILL", "receiver")
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer proxy.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if err := probe.Send(ctx, &http.Client{}, proxy.URL, token, []event.Event{e}); err == nil {
		t.Fatal("lost response was not injected")
	}
	compose(t, "up", "-d", "--no-deps", "receiver")
	defer compose(t, "up", "-d", "--no-deps", "receiver")
	waitReceiver(t, receiver, token)
	send(t, receiver, token, []event.Event{e})
	reconcile(t, es, []event.Event{e})
}
func waitReceiver(t *testing.T, receiver, token string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		e := probe.Event("demo", "readiness")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := probe.Send(ctx, &http.Client{Timeout: 2 * time.Second}, receiver, token, []event.Event{e})
		cancel()
		if err == nil {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("receiver failed to recover")
}
func TestFaultElasticsearchOutage(t *testing.T) {
	receiver, es, token := faultEnv(t)
	compose(t, "pause", "elasticsearch")
	paused := true
	defer func() {
		if paused {
			compose(t, "unpause", "elasticsearch")
		}
	}()
	events := []event.Event{}
	for i := 0; i < 32; i++ {
		events = append(events, probe.Event("demo", "outage"))
	}
	send(t, receiver, token, events)
	time.Sleep(6 * time.Second)
	compose(t, "unpause", "elasticsearch")
	paused = false
	reconcile(t, es, events)
}
func TestFaultKafkaOutage(t *testing.T) {
	receiver, es, token := faultEnv(t)
	compose(t, "pause", "kafka")
	paused := true
	defer func() {
		if paused {
			compose(t, "unpause", "kafka")
		}
	}()
	e := probe.Event("demo", "brokeroutage")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	err := probe.Send(ctx, &http.Client{Timeout: 25 * time.Second}, receiver, token, []event.Event{e})
	cancel()
	if err == nil {
		t.Fatal("false acknowledgement while broker unavailable")
	}
	compose(t, "unpause", "kafka")
	paused = false
	waitReceiver(t, receiver, token)
	send(t, receiver, token, []event.Event{e})
	reconcile(t, es, []event.Event{e})
}
func TestFaultVectorRotationAndRestart(t *testing.T) {
	receiver, es, token := faultEnv(t)
	events := []event.Event{}
	for i := 0; i < 24; i++ {
		events = append(events, probe.Event("demo", "vectorrecovery"))
	}
	name := filepath.Join("..", "fixtures", "recovery_"+events[0].Event.ID+".ndjson")
	rotated := strings.TrimSuffix(name, ".ndjson") + ".1.ndjson"
	defer os.Remove(name)
	defer os.Remove(rotated)
	write := func(path string, items []event.Event) {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range items {
			if err := json.NewEncoder(f).Encode(e); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	compose(t, "stop", "receiver")
	defer compose(t, "up", "-d", "--no-deps", "receiver")
	write(name, events[:12])
	compose(t, "--profile", "agent", "up", "-d", "--no-deps", "vector")
	time.Sleep(2 * time.Second)
	compose(t, "kill", "-s", "SIGKILL", "vector")
	if err := os.Rename(name, rotated); err != nil {
		t.Fatal(err)
	}
	write(name, events[12:])
	compose(t, "--profile", "agent", "up", "-d", "--no-deps", "vector")
	compose(t, "up", "-d", "--no-deps", "receiver")
	waitReceiver(t, receiver, token)
	reconcile(t, es, events)
}
func TestFaultSnapshotRestore(t *testing.T) {
	receiver, es, token := faultEnv(t)
	e := probe.Event("demo", "snapshot")
	send(t, receiver, token, []event.Event{e})
	reconcile(t, es, []event.Event{e})
	w := event.Wrap(e, time.Now())
	repo := "apex-local"
	name := "test-" + e.Event.ID
	esRequest(t, "PUT", "/_snapshot/"+repo, map[string]any{"type": "fs", "settings": map[string]string{"location": "/snapshots"}})
	esRequest(t, "PUT", "/_snapshot/"+repo+"/"+name+"?wait_for_completion=true", map[string]any{"indices": w.Index, "include_global_state": false})
	restored := "restored-" + name
	esRequest(t, "POST", "/_snapshot/"+repo+"/"+name+"/_restore?wait_for_completion=true", map[string]any{"indices": w.Index, "include_global_state": false, "rename_pattern": "(.+)", "rename_replacement": restored})
	raw := esRequest(t, "GET", "/"+restored+"/_doc/"+w.ID, nil)
	var doc struct {
		Source event.Envelope `json:"_source"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Source.ID != w.ID || doc.Source.Index != w.Index || doc.Source.Fingerprint != w.Fingerprint || doc.Source.Validate() != nil {
		t.Fatal("snapshot payload mismatch")
	}
}

// The child writes its milestone only after real ES confirmation, before any commit.
func TestCrashWindowChild(t *testing.T) {
	if os.Getenv("APEX_CHILD") != "index-before-commit" {
		return
	}
	c, err := config.Load("indexer")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kafka.New(c, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	w := indexer.Worker{Sink: elasticsearch.New(c.ESURL, c.ESKey), Publisher: kafka.Publisher{Client: cl}, DLQ: c.DLQ, Metrics: &telemetry.Metrics{}}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		f := cl.PollRecords(ctx, 128)
		for _, r := range f.Records() {
			var e event.Envelope
			if json.Unmarshal(r.Value, &e) == nil && e.ID == os.Getenv("APEX_TARGET_ID") {
				if _, err := w.Process(ctx, []*kgo.Record{r}); err != nil {
					t.Fatal(err)
				}
				b, _ := json.Marshal(r)
				marker := os.Getenv("APEX_MILESTONE")
				if err := os.WriteFile(marker+".tmp", b, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(marker+".tmp", marker); err != nil {
					t.Fatal(err)
				}
				select {
				case <-ctx.Done():
					t.Fatal("parent never killed child")
				}
			}
		}
		cl.AllowRebalance()
	}
	t.Fatal(ctx.Err())
}
func TestFaultIndexerCrashBeforeCommit(t *testing.T) {
	receiver, es, token := faultEnv(t)
	e := probe.Event("demo", "crashwindow")
	target := event.Wrap(e, time.Now())
	group := "apex-fault-" + e.Event.ID
	// Keep both consumers on the same starting offsets. This fixture witnesses
	// one uncommitted event even when the broker retains earlier load runs.
	compose(t, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
		"--bootstrap-server", "kafka:9092", "--group", group, "--topic", "apex.events.v1",
		"--reset-offsets", "--to-latest", "--execute")
	marker := filepath.Join(t.TempDir(), "indexed.json")
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-test.run=^TestCrashWindowChild$", "-test.v")
	cmd.Env = append(os.Environ(), "APEX_CHILD=index-before-commit", "KAFKA_BROKERS=localhost:19092", "KAFKA_GROUP="+group, "KAFKA_TOPICS=apex.events.v1", "APEX_TARGET_ID="+target.ID, "APEX_MILESTONE="+marker)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()
	send(t, receiver, token, []event.Event{e})
	deadline := time.Now().Add(60 * time.Second)
	var raw []byte
	for time.Now().Before(deadline) {
		raw, err = os.ReadFile(marker)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("milestone not reached: %s", output.String())
	}
	var previous kgo.Record
	if json.Unmarshal(raw, &previous) != nil {
		t.Fatal("invalid milestone")
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	t.Setenv("KAFKA_BROKERS", "localhost:19092")
	t.Setenv("KAFKA_GROUP", group)
	t.Setenv("KAFKA_TOPICS", "apex.events.v1")
	c, err := config.Load("indexer")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kafka.New(c, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	found := false
	for !found && ctx.Err() == nil {
		f := cl.PollRecords(ctx, 128)
		for _, r := range f.Records() {
			var env event.Envelope
			_ = json.Unmarshal(r.Value, &env)
			if env.ID == target.ID {
				if r.Offset != previous.Offset || r.Partition != previous.Partition {
					t.Fatal("wrong replay location")
				}
				found = true
			}
		}
		cl.AllowRebalance()
	}
	if !found {
		t.Fatal("uncommitted event did not replay")
	}
	reconcile(t, es, []event.Event{e})
	res, err := elasticsearch.New(es, "").Bulk(context.Background(), []event.Envelope{target})
	if err != nil || res[0] != elasticsearch.Duplicate {
		t.Fatal("crash replay not idempotent", res, err)
	}
}
