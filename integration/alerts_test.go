//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/ops"
	"apexanalytic/internal/probe"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBrokenSourceTriggersIndependentAlertAndRecovers(t *testing.T) {
	receiver, es, token := faultEnv(t)
	compose(t, "--profile", "agent", "up", "-d", "--no-deps", "vector")
	e := probe.Event("demo", "alertrecovery")
	name := filepath.Join("..", "fixtures", "alert_"+e.Event.ID+".ndjson")
	defer os.Remove(name)
	faultAt := time.Now().UTC()
	compose(t, "stop", "vector")
	defer compose(t, "--profile", "agent", "up", "-d", "--no-deps", "vector")
	raw, _ := json.Marshal(e)
	if err := os.WriteFile(name, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(100 * time.Second)
	fired := false
	var instance string
	for time.Now().Before(deadline) {
		res, err := client.Get("http://localhost:9091/api/v1/alerts")
		if err == nil {
			b, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
			_ = res.Body.Close()
			var result struct {
				Data struct {
					Alerts []struct {
						Labels   map[string]string `json:"labels"`
						State    string            `json:"state"`
						ActiveAt time.Time         `json:"activeAt"`
					} `json:"alerts"`
				} `json:"data"`
			}
			if json.Unmarshal(b, &result) == nil {
				for _, a := range result.Data.Alerts {
					if a.Labels["alertname"] == "ApexVectorUnavailable" && a.State == "firing" &&
						!a.ActiveAt.Before(faultAt) && a.Labels["instance"] != "" {
						fired = true
						instance = a.Labels["instance"]
					}
				}
			}
		}
		if fired {
			break
		}
		time.Sleep(time.Second)
	}
	if !fired {
		t.Fatal("broken source did not trigger useful alert")
	}
	deadline = time.Now().Add(30 * time.Second)
	delivered := false
	for time.Now().Before(deadline) {
		logs, err := dockerTest(t, "exec", "apexanalytic-ops-1", "tail", "-n", "500", "/data/alerts.ndjson")
		if err == nil && ops.HasFiringReceipt(logs, "ApexVectorUnavailable", instance, faultAt) {
			delivered = true
			break
		}
		time.Sleep(time.Second)
	}
	if !delivered {
		t.Fatal("Alertmanager did not reach independent durable alert receiver")
	}
	compose(t, "--profile", "agent", "up", "-d", "--no-deps", "vector")
	waitReceiver(t, receiver, token)
	reconcile(t, es, []event.Event{e})
	t.Log("source unavailable alert fired and reached fsynced operations history; persisted source ID recovered")
}
