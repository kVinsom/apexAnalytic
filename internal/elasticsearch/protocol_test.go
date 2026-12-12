package elasticsearch

import (
	"apexanalytic/internal/event"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// IDX-02: malformed results and lookup uncertainty cannot turn into success.
func TestBulkResponseProtocolMatrix(t *testing.T) {
	for _, body := range []string{`{`, `{"items":[]}`, `{"items":[{}]}`, `{"items":[{"index":{"status":201}}]}`, `{"items":[{"create":{"status":201},"delete":{"status":201}}]}`, `{"items":[{"create":{"status":201}},{"create":{"status":201}}]}`, strings.Repeat("x", (8<<20)+1)} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
		_, err := New(srv.URL, "").Bulk(context.Background(), []event.Envelope{envelope()})
		srv.Close()
		if err == nil {
			t.Fatal("malformed bulk accepted")
		}
	}
}

func TestMixedBulkClassifications(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"items":[{"create":{"status":201}},{"create":{"status":429}},{"create":{"status":503}},{"create":{"status":400,"error":{"type":"mapper_parsing_exception"}}},{"create":{"status":400,"error":{"type":"unknown"}}},{"create":{"status":0}}]}`)
	}))
	defer srv.Close()
	items := make([]event.Envelope, 6)
	for i := range items {
		items[i] = envelope()
	}
	got, err := New(srv.URL, "").Bulk(context.Background(), items)
	if err != nil || !reflect.DeepEqual(got, []Result{Success, Retry, Retry, Permanent, Retry, Retry}) {
		t.Fatal(got, err)
	}
}

func TestConflictRequiresValidatedContent(t *testing.T) {
	for _, mode := range []string{"identical", "tampered", "recomputed", "missing", "forbidden", "malformed"} {
		t.Run(mode, func(t *testing.T) {
			e := envelope()
			stored := e
			if mode == "tampered" || mode == "recomputed" {
				stored.Event.Message = "changed"
			}
			if mode == "recomputed" {
				stored = event.Wrap(stored.Event, stored.Received)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/_mget" {
					fmt.Fprint(w, `{"items":[{"create":{"status":409}}]}`)
					return
				}
				switch mode {
				case "missing":
					w.WriteHeader(404)
					return
				case "forbidden":
					w.WriteHeader(403)
					return
				case "malformed":
					fmt.Fprint(w, `{`)
					return
				}
				writeDocuments(w, stored)
			}))
			defer srv.Close()
			got, err := New(srv.URL, "").Bulk(context.Background(), []event.Envelope{e})
			if mode == "missing" || mode == "forbidden" || mode == "malformed" {
				if err == nil {
					t.Fatal("lookup uncertainty completed")
				}
				return
			}
			want := Conflict
			if mode == "identical" {
				want = Duplicate
			}
			if err != nil || len(got) != 1 || got[0] != want {
				t.Fatal(got, err)
			}
		})
	}
}

func TestConflictLookupsBatchAndPreserveItemPositions(t *testing.T) {
	items := make([]event.Envelope, 4)
	for i := range items {
		e := envelope()
		e.Event.Event.ID = fmt.Sprint(i)
		items[i] = event.Wrap(e.Event, e.Received)
	}
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_bulk" {
			fmt.Fprint(w, `{"items":[{"create":{"status":409}},{"create":{"status":201}},{"create":{"status":409}},{"create":{"status":409}}]}`)
			return
		}
		requests++
		var req struct{ Docs []documentKey }
		if r.Method != "POST" || r.URL.Path != "/_mget" || json.NewDecoder(r.Body).Decode(&req) != nil ||
			!reflect.DeepEqual(req.Docs, []documentKey{{items[0].Index, items[0].ID}, {items[2].Index, items[2].ID}, {items[3].Index, items[3].ID}}) {
			w.WriteHeader(400)
			return
		}
		conflict := items[2]
		conflict.Event.Message = "changed"
		conflict = event.Wrap(conflict.Event, conflict.Received)
		_ = json.NewEncoder(w).Encode(map[string]any{"docs": []map[string]any{
			{"_id": items[0].ID, "_index": items[0].Index, "found": true, "_source": items[0]},
			{"_id": items[2].ID, "_index": items[2].Index, "found": true, "_source": conflict},
			{"_id": items[3].ID, "_index": items[3].Index, "found": false},
		}})
	}))
	defer srv.Close()
	got, err := New(srv.URL, "").Bulk(t.Context(), items)
	if err != nil || requests != 1 || !reflect.DeepEqual(got, []Result{Duplicate, Success, Conflict, Retry}) {
		t.Fatal(requests, got, err)
	}
}

func TestBulk413SplitsAndPreservesOrder(t *testing.T) {
	for _, n := range []int{1, 4, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			var accepted []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				d := json.NewDecoder(r.Body)
				var docs []event.Envelope
				for d.More() {
					var action map[string]any
					var e event.Envelope
					if err := d.Decode(&action); err != nil {
						w.WriteHeader(400)
						return
					}
					if err := d.Decode(&e); err != nil {
						w.WriteHeader(400)
						return
					}
					docs = append(docs, e)
				}
				if len(docs) > 1 || n == 1 {
					w.WriteHeader(413)
					return
				}
				accepted = append(accepted, docs[0].ID)
				fmt.Fprint(w, `{"items":[{"create":{"status":201}}]}`)
			}))
			defer srv.Close()
			items := make([]event.Envelope, n)
			var wantIDs []string
			for i := range items {
				e := envelope()
				e.Event.Event.ID = fmt.Sprint(i)
				items[i] = event.Wrap(e.Event, e.Received)
				wantIDs = append(wantIDs, items[i].ID)
			}
			got, err := New(srv.URL, "").Bulk(context.Background(), items)
			if err != nil || len(got) != n {
				t.Fatal(got, err)
			}
			if n == 1 {
				if got[0] != Permanent {
					t.Fatal(got)
				}
				return
			}
			for _, r := range got {
				if r != Success {
					t.Fatal(got)
				}
			}
			if !reflect.DeepEqual(accepted, wantIDs) {
				t.Fatal("split changed order", accepted, wantIDs)
			}
		})
	}
}
