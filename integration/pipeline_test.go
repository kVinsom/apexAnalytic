//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRealPipelineReplay(t *testing.T) {
	base := os.Getenv("RECEIVER_URL")
	es := os.Getenv("ES_URL")
	token := os.Getenv("APEX_AGENT_TOKEN")
	if base == "" || es == "" || token == "" {
		t.Fatal("set RECEIVER_URL, ES_URL and APEX_AGENT_TOKEN for real-stack test")
	}
	client := &http.Client{Timeout: 35 * time.Second}
	ids := map[string]event.Envelope{}
	var batch bytes.Buffer
	for i := 0; i < 12; i++ {
		e := event.Event{SchemaVersion: 1, Timestamp: time.Now().UTC(), SiteID: "demo", Message: fmt.Sprintf("oracle-%d", i)}
		e.Event.ID = fmt.Sprintf("integration-%d-%d", time.Now().UnixNano(), i)
		e.Event.Created = e.Timestamp
		e.Event.Dataset = "integration"
		e.Service.Name = "oracle"
		e.Host.ID = "test"
		e.Apex.LogType = "application"
		if i == 0 {
			e.Message = strings.Repeat("<", 32768)
		}
		e.Log.Level = "info"
		w := event.Wrap(e, time.Now())
		ids[w.ID] = w
		_ = json.NewEncoder(&batch).Encode(e)
	}
	wire := bytes.ReplaceAll(batch.Bytes(), []byte(`\u003c`), []byte("<"))
	for attempt := 0; attempt < 2; attempt++ {
		r, _ := http.NewRequest("POST", base+"/v1/events", bytes.NewReader(wire))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/x-ndjson")
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != 204 {
			t.Fatal("acceptance", res.StatusCode)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for len(ids) > 0 && ctx.Err() == nil {
		for id, e := range ids {
			r, _ := http.NewRequestWithContext(ctx, "GET", es+"/"+e.Index+"/_doc/"+id, nil)
			res, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(io.LimitReader(res.Body, event.MaxStoredBytes+4096))
			_ = res.Body.Close()
			if res.StatusCode == 200 {
				var doc struct {
					Source event.Envelope `json:"_source"`
				}
				if json.Unmarshal(raw, &doc) != nil || doc.Source.ID != e.ID || doc.Source.Index != e.Index || doc.Source.Fingerprint != e.Fingerprint || doc.Source.Validate() != nil {
					t.Fatal("payload corruption", id)
				}
				delete(ids, id)
			}
		}
		if len(ids) > 0 {
			time.Sleep(250 * time.Millisecond)
		}
	}
	if len(ids) > 0 {
		t.Fatalf("%d centrally acknowledged IDs unreconciled", len(ids))
	}
}
