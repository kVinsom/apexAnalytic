package elasticsearch

import (
	"apexanalytic/internal/event"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func envelope() event.Envelope {
	e := event.Event{SchemaVersion: 1, Timestamp: time.Now().UTC(), SiteID: "demo"}
	e.Event.ID = "id"
	e.Event.Created = e.Timestamp
	e.Event.Dataset = "app"
	e.Service.Name = "svc"
	e.Host.ID = "host"
	e.Log.Level = "info"
	e.Apex.LogType = "access"
	return event.Wrap(e, time.Now())
}
func TestBulkItemsAndConflicts(t *testing.T) {
	e := envelope()
	for _, tc := range []struct {
		status int
		kind   string
		result Result
	}{{201, "", Success}, {429, "", Retry}, {400, "mapper_parsing_exception", Permanent}, {409, "", Duplicate}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/_mget" {
					writeDocuments(w, e)
					return
				}
				fmt.Fprintf(w, `{"items":[{"create":{"status":%d,"error":{"type":%q}}}]}`, tc.status, tc.kind)
			}))
			defer srv.Close()
			results, err := New(srv.URL, "").Bulk(context.Background(), []event.Envelope{e})
			if err != nil || len(results) != 1 || results[0] != tc.result {
				t.Fatal(results, err)
			}
		})
	}
}
func TestTruncatedResponseAndConflict(t *testing.T) {
	e := envelope()
	for _, body := range []string{`{"items":[]}`, `{`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
		_, err := New(srv.URL, "").Bulk(context.Background(), []event.Envelope{e})
		srv.Close()
		if err == nil {
			t.Fatal("accepted truncated result")
		}
	}
	other := e.Event
	other.Message = "changed"
	stored := event.Wrap(other, time.Now())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_mget" {
			writeDocuments(w, stored)
			return
		}
		_, _ = w.Write([]byte(`{"items":[{"create":{"status":409}}]}`))
	}))
	defer srv.Close()
	results, err := New(srv.URL, "").Bulk(context.Background(), []event.Envelope{e})
	if err != nil || results[0] != Conflict {
		t.Fatal(results, err)
	}
}

func writeDocuments(w http.ResponseWriter, items ...event.Envelope) {
	docs := make([]map[string]any, 0, len(items))
	for _, item := range items {
		docs = append(docs, map[string]any{"_index": item.Index, "_id": item.ID, "found": true, "_source": item})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"docs": docs})
}
