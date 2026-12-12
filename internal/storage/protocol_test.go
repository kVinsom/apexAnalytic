package storage

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

// DATA-04: selection uses exact owned names; dry-run cannot mutate storage.
func TestRetainDryRunAndApplyPaths(t *testing.T) {
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)
	var deleted []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "ApiKey fixture-key" {
			w.WriteHeader(401)
			return
		}
		if r.Method == "GET" {
			_ = json.NewEncoder(w).Encode([]map[string]string{{"index": "apex-v1-app-2026.10.17"}, {"index": "apex-v1-app-2026.10.18"}, {"index": "apex-v1-app-2026.11.17"}, {"index": "foreign-2020.01.01"}, {"index": "apex-v1-*-2020.01.01"}, {"index": "apex-v1-app-2026.02.30"}})
			return
		}
		deleted = append(deleted, r.URL.Path)
		_, _ = w.Write([]byte(`{"acknowledged":true}`))
	}))
	defer srv.Close()
	c := Client{URL: srv.URL, Key: "fixture-key", HTTP: srv.Client()}
	for _, apply := range []bool{false, true} {
		got, err := c.Retain(context.Background(), now, 30, apply)
		if err != nil || !reflect.DeepEqual(got, []string{"apex-v1-app-2026.10.17"}) {
			t.Fatal(got, err)
		}
		if !apply && len(deleted) != 0 {
			t.Fatal("dry-run deleted indices")
		}
	}
	if !reflect.DeepEqual(deleted, []string{"/apex-v1-app-2026.10.17"}) {
		t.Fatal(deleted)
	}
}

// DATA-05 / DATA-06: invalid names and dry runs make zero network mutations.
func TestSnapshotAndRestoreValidationAndDryRun(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(500) }))
	defer srv.Close()
	c := Client{URL: srv.URL, HTTP: srv.Client()}
	ctx := context.Background()
	if _, err := c.Snapshot(ctx, "apex-local", "apex-test", true, false); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Restore(ctx, "apex-local", "apex-test", "restored-test", false); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "../foreign", "*", "UPPER"} {
		if _, err := c.Snapshot(ctx, name, "apex-test", true, true); err == nil {
			t.Fatal("unsafe snapshot name", name)
		}
	}
	for _, prefix := range []string{"", "live", "restored-../other", "restored-*"} {
		if _, err := c.Restore(ctx, "apex-local", "apex-test", prefix, true); err == nil {
			t.Fatal("unsafe restore prefix", prefix)
		}
	}
	if calls != 0 {
		t.Fatal("validation or dry-run contacted storage", calls)
	}
}

func TestSnapshotAndRestoreRequireCompletedShards(t *testing.T) {
	for _, test := range []struct {
		name, body            string
		snapshotOK, restoreOK bool
	}{
		{"complete", `{"snapshot":{"state":"SUCCESS","shards":{"total":2,"successful":2,"failed":0}}}`, true, true},
		{"restore completion", `{"snapshot":{"shards":{"total":1,"successful":1,"failed":0}}}`, false, true},
		{"partial", `{"snapshot":{"state":"PARTIAL","shards":{"total":2,"successful":1,"failed":1}}}`, false, false},
		{"failed", `{"snapshot":{"state":"FAILED","shards":{"total":1,"successful":0,"failed":1}}}`, false, false},
		{"incomplete count", `{"snapshot":{"state":"SUCCESS","shards":{"total":2,"successful":1,"failed":0}}}`, false, false},
		{"accepted only", `{"accepted":true}`, false, false},
		{"malformed", "{", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(test.body))
			}))
			defer srv.Close()
			c := Client{URL: srv.URL, HTTP: srv.Client()}
			_, snapshotErr := c.Snapshot(t.Context(), "repo", "name", false, true)
			_, restoreErr := c.Restore(t.Context(), "repo", "name", "restored-check", true)
			if (snapshotErr == nil) != test.snapshotOK || (restoreErr == nil) != test.restoreOK {
				t.Fatal(snapshotErr, restoreErr)
			}
		})
	}
}
