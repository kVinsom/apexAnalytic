//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestVectorDiskBufferExhaustionAndRecovery(t *testing.T) {
	faultEnv(t)
	const count = 9000
	dir := t.TempDir()
	base := probe.Event("demo", "bufferfault")
	base.Message = strings.Repeat("x", 32000)
	expected := map[string]string{}
	file, err := os.Create(filepath.Join(dir, "events.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		e := base
		e.Event.ID = base.Event.ID + "-" + strconv.Itoa(i)
		wrapped := event.Wrap(e, time.Now())
		expected[e.Event.ID] = wrapped.Fingerprint
		if err = json.NewEncoder(file).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	if err = file.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	var available atomic.Bool
	var mu sync.Mutex
	seen := map[string]bool{}
	corrupt := 0
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !available.Load() {
			w.WriteHeader(503)
			return
		}
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			g, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, "gzip", 400)
				return
			}
			defer g.Close()
			reader = g
		}
		s := bufio.NewScanner(io.LimitReader(reader, 1<<20))
		s.Buffer(make([]byte, 4096), 65537)
		for s.Scan() {
			e, err := event.Parse(s.Bytes())
			mu.Lock()
			if err != nil || event.Wrap(e, time.Now()).Fingerprint != expected[e.Event.ID] {
				corrupt++
			} else {
				seen[e.Event.ID] = true
			}
			mu.Unlock()
		}
		if s.Err() != nil {
			http.Error(w, "framing", 400)
			return
		}
		w.WriteHeader(204)
	}))
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	server.Listener = listener
	server.Start()
	defer server.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	config, err := os.ReadFile("../deploy/vector/vector.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := strings.ReplaceAll(string(config), "/var/lib/vector", "/state")
	cfg = strings.ReplaceAll(cfg, "/logs/*.ndjson", "/fixture/events.ndjson")
	cfg = strings.ReplaceAll(cfg, "http://receiver:8080/v1/events", fmt.Sprintf("http://host.docker.internal:%d/events", port))
	cfg = strings.ReplaceAll(cfg, "max_size: 27000000000", "max_size: 268435488")
	if err = os.WriteFile(filepath.Join(dir, "vector.yaml"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	name := "apex-vector-full-" + base.Event.ID
	volume := name + "-data"
	defer func() { _, _ = dockerTest(t, "rm", "-f", name); _, _ = dockerTest(t, "volume", "rm", volume) }()
	out, err := runVectorWithHostSink(t, name, port, "--memory", "512m", "--memory-swap", "512m", "-p", "127.0.0.1::9598", "--mount", "type=bind,source="+dir+",target=/fixture,readonly", "--mount", "type=volume,source="+volume+",target=/state", "-e", "APEX_AGENT_TOKEN=fixture-only-token", "--entrypoint", "vector", "timberio/vector:0.45.0-debian", "--config", "/fixture/vector.yaml")
	if err != nil {
		t.Fatal(out, err)
	}
	mapped, err := dockerTest(t, "port", name, "9598/tcp")
	if err != nil {
		t.Fatal(mapped, err)
	}
	metricsURL := "http://" + strings.TrimSpace(mapped) + "/metrics"
	client := &http.Client{Timeout: 3 * time.Second}
	peak := float64(0)
	deadline := time.Now().Add(75 * time.Second)
	// The pinned disk implementation reserves a 128MiB segment; usable
	// occupancy can block at roughly half the minimum configured budget.
	usable := float64(268435488 - (128 << 20))
	for time.Now().Before(deadline) {
		res, err := client.Get(metricsURL)
		if err == nil {
			raw, _ := io.ReadAll(io.LimitReader(res.Body, 2<<20))
			_ = res.Body.Close()
			for _, line := range strings.Split(string(raw), "\n") {
				if strings.HasPrefix(line, "vector_buffer_byte_size{") && strings.Contains(line, `component_id="central"`) {
					fields := strings.Fields(line[strings.LastIndex(line, "}")+1:])
					if len(fields) == 0 {
						continue
					}
					value, _ := strconv.ParseFloat(fields[0], 64)
					peak = max(peak, value)
				}
			}
		}
		if peak >= .99*usable {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if peak < .99*usable {
		logs, _ := dockerTest(t, "logs", name)
		t.Fatalf("configured buffer exhaustion not reached: peak=%g\n%s", peak, logs)
	}
	memory, _ := dockerTest(t, "stats", "--no-stream", "--format", "{{.MemUsage}}", name)
	if _, err = dockerTest(t, "kill", name); err != nil {
		t.Fatal(err)
	}
	available.Store(true)
	if _, err = dockerTest(t, "start", name); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(120 * time.Second)
	n := 0
	lastCount, lastProgress := 0, time.Now()
	for time.Now().Before(deadline) {
		mu.Lock()
		n = len(seen)
		bad := corrupt
		mu.Unlock()
		if bad > 0 {
			t.Fatal("recovered payload corruption", bad)
		}
		if n == count {
			break
		}
		if n != lastCount {
			lastCount = n
			lastProgress = time.Now()
		}
		if n > count*99/100 && time.Since(lastProgress) > 5*time.Second {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	automatic := n
	if n != count {
		var missing []string
		mu.Lock()
		for id := range expected {
			if !seen[id] {
				missing = append(missing, id)
			}
		}
		mu.Unlock()
		t.Logf("automatic recovered %d/%d; retained source rescan required for %v", n, count, missing)
		if _, err = dockerTest(t, "rm", "-f", name); err != nil {
			t.Fatal(err)
		}
		out, err = runVectorWithHostSink(t, name, port, "--memory", "512m", "--memory-swap", "512m", "--mount", "type=bind,source="+dir+",target=/fixture,readonly", "--mount", "type=volume,source="+volume+",target=/state", "-e", "APEX_AGENT_TOKEN=fixture-only-token", "-e", "APEX_RESCAN_RETAINED=true", "--entrypoint", "vector", "timberio/vector:0.45.0-debian", "--config", "/fixture/vector.yaml")
		if err != nil {
			t.Fatal(out, err)
		}
		deadline = time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			n = len(seen)
			bad := corrupt
			mu.Unlock()
			if bad > 0 {
				t.Fatal("rescan changed immutable payload", bad)
			}
			if n == count {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	if n != count {
		logs, _ := dockerTest(t, "logs", name)
		t.Fatalf("retained source recovery failed: %d/%d\n%s", n, count, logs)
	}
	t.Logf("source persisted=%d automatic=%d final recovered=%d peak disk buffer bytes=%.0f memory=%s; collector fixture, no Kafka capacity claim", count, automatic, n, peak, strings.TrimSpace(memory))
}
