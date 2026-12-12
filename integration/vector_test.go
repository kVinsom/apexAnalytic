//go:build integration

package integration

import (
	"apexanalytic/internal/probe"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func dockerTest(t *testing.T, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return string(out), err
}

func runVectorWithHostSink(t *testing.T, name string, port int, args ...string) (string, error) {
	t.Helper()
	run := []string{"run", "-d", "--name", name}
	if runtime.GOOS == "linux" {
		run = append(run, "--add-host", "host.docker.internal:host-gateway")
	}
	out, err := dockerTest(t, append(run, args...)...)
	if err != nil {
		return out, err
	}
	evidence, err := dockerTest(t, "exec", name, "timeout", "5", "bash", "-c", fmt.Sprintf("true </dev/tcp/host.docker.internal/%d", port))
	if err != nil {
		return evidence, fmt.Errorf("Vector fixture cannot reach host HTTP sink: %w", err)
	}
	return out, nil
}
func TestVectorActualHTTPRetryMatrix(t *testing.T) {
	faultEnv(t)
	for _, status := range []int{401, 403, 413, 429, 503, 0} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var mu sync.Mutex
			var ids []string
			observed := make(chan struct{}, 8)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				var value struct {
					Event struct {
						ID string `json:"id"`
					} `json:"event"`
				}
				_ = json.NewDecoder(io.LimitReader(reader, 128<<10)).Decode(&value)
				mu.Lock()
				ids = append(ids, value.Event.ID)
				n := len(ids)
				mu.Unlock()
				observed <- struct{}{}
				if n == 1 {
					if status == 0 {
						c, _, err := w.(http.Hijacker).Hijack()
						if err == nil {
							_ = c.Close()
						}
						return
					}
					w.WriteHeader(status)
					return
				}
				w.WriteHeader(204)
			})
			server := httptest.NewUnstartedServer(handler)
			listener, err := net.Listen("tcp", "0.0.0.0:0")
			if err != nil {
				t.Fatal(err)
			}
			server.Listener = listener
			server.Start()
			defer server.Close()
			port := listener.Addr().(*net.TCPAddr).Port
			dir := t.TempDir()
			e := probe.Event("demo", "vectorprotocol")
			raw, _ := json.Marshal(e)
			if err := os.WriteFile(filepath.Join(dir, "events.ndjson"), append(raw, '\n'), 0600); err != nil {
				t.Fatal(err)
			}
			config, err := os.ReadFile("../deploy/vector/vector.yaml")
			if err != nil {
				t.Fatal(err)
			}
			cfg := strings.ReplaceAll(string(config), "/var/lib/vector", "/state")
			cfg = strings.ReplaceAll(cfg, "/logs/*.ndjson", "/fixture/events.ndjson")
			cfg = strings.ReplaceAll(cfg, "http://receiver:8080/v1/events", fmt.Sprintf("http://host.docker.internal:%d/events", port))
			cfg = strings.ReplaceAll(cfg, "max_events: 128", "max_events: 1")
			cfg = strings.ReplaceAll(cfg, "max_size: 27000000000", "max_size: 268435488")
			configPath := filepath.Join(dir, "vector.yaml")
			if err := os.WriteFile(configPath, []byte(cfg), 0600); err != nil {
				t.Fatal(err)
			}
			name := "apex-vector-http-" + e.Event.ID
			volume := name + "-data"
			defer func() { _, _ = dockerTest(t, "rm", "-f", name); _, _ = dockerTest(t, "volume", "rm", volume) }()
			out, err := runVectorWithHostSink(t, name, port, "--mount", "type=bind,source="+dir+",target=/fixture,readonly", "--mount", "type=volume,source="+volume+",target=/state", "-e", "APEX_AGENT_TOKEN=fixture-only-token", "--entrypoint", "vector", "timberio/vector:0.45.0-debian", "--config", "/fixture/vector.yaml")
			if err != nil {
				t.Fatal(out, err)
			}
			select {
			case <-observed:
			case <-time.After(15 * time.Second):
				logs, _ := dockerTest(t, "logs", name)
				t.Fatal("no Vector request", logs)
			}
			retry := status == 429 || status == 503 || status == 0
			if retry {
				select {
				case <-observed:
				case <-time.After(15 * time.Second):
					t.Fatal("retryable response was discarded")
				}
			} else {
				select {
				case <-observed:
					t.Fatal("permanent response unexpectedly retried")
				case <-time.After(2 * time.Second):
				}
			}
			mu.Lock()
			defer mu.Unlock()
			for _, id := range ids {
				if id != e.Event.ID {
					t.Fatal("Vector retry changed identity", ids)
				}
			}
			t.Logf("status=%d attempts=%d identity=%s", status, len(ids), e.Event.ID)
		})
	}
}
func TestVectorUnwritableStateHasNoConfirmation(t *testing.T) {
	faultEnv(t)
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	e := probe.Event("demo", "diskfault")
	raw, _ := json.Marshal(e)
	input := filepath.Join(dir, "events.ndjson")
	if err := os.WriteFile(input, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	config, err := os.ReadFile("../deploy/vector/vector.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := strings.ReplaceAll(string(config), "/var/lib/vector", "/state")
	cfg = strings.ReplaceAll(cfg, "/logs/*.ndjson", "/fixture/events.ndjson")
	if err := os.WriteFile(filepath.Join(dir, "vector.yaml"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := dockerTest(t, "run", "--rm", "--read-only", "--mount", "type=bind,source="+dir+",target=/fixture,readonly", "--mount", "type=bind,source="+state+",target=/state,readonly", "-e", "APEX_AGENT_TOKEN=fixture-only-token", "--entrypoint", "vector", "timberio/vector:0.45.0-debian", "--config", "/fixture/vector.yaml")
	if err == nil {
		t.Fatal("unwritable durable state accepted startup")
	}
	if !strings.Contains(strings.ToLower(out), "read-only") && !strings.Contains(strings.ToLower(out), "permission") {
		t.Fatal("fault did not reach storage boundary", out)
	}
	preserved, err := os.ReadFile(input)
	if err != nil || strings.TrimSpace(string(preserved)) != string(raw) {
		t.Fatal("source changed on disk failure", err)
	}
	t.Log("unwritable state rejected; source-persisted identity retained")
}
