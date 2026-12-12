package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRetentionCannotResurrectAcceptedBuckets(t *testing.T) {
	now := time.Date(2026, 11, 16, 18, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		want bool
	}{{"apex-v1-access-2026.10.16", true}, {"apex-v1-access-2026.10.17", false}, {"apex-v1-access-2026.11.16", false}, {"unrelated-2020.01.01", false}, {"apex-v1-*-2020.01.01", false}} {
		if got := Expired(tc.name, now, 30); got != tc.want {
			t.Fatal(tc.name, got)
		}
	}
	if Expired("apex-v1-access-2020.01.01", now, 1) {
		t.Fatal("maintenance shortened declared replay window")
	}
}

func TestSnapshotDeletionRequiresCompletedOwnedExpiredSnapshot(t *testing.T) {
	now := time.Date(2026, 11, 16, 18, 0, 0, 0, time.UTC)
	old := now.AddDate(0, 0, -91).UnixMilli()
	var deleted []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			fmt.Fprintf(w, `{"snapshots":[{"snapshot":"apex-20260101t000000","state":"SUCCESS","end_time_in_millis":%d},{"snapshot":"apex-20260102t000000","state":"IN_PROGRESS","end_time_in_millis":%d},{"snapshot":"unrelated-20260101t000000","state":"SUCCESS","end_time_in_millis":%d},{"snapshot":"apex-20261116t000000","state":"SUCCESS","end_time_in_millis":%d}]}`, old, old, old, now.UnixMilli())
			return
		}
		deleted = append(deleted, r.URL.Path)
		fmt.Fprint(w, `{ "acknowledged":true }`)
	}))
	defer srv.Close()
	c := Client{URL: srv.URL, HTTP: srv.Client()}
	for _, apply := range []bool{false, true} {
		selected, err := c.PruneSnapshots(context.Background(), "apex-local", now, 90, apply)
		if err != nil || len(selected) != 1 || selected[0] != "apex-20260101t000000" {
			t.Fatal(selected, err)
		}
		if !apply && len(deleted) != 0 {
			t.Fatal("dry-run deleted snapshots")
		}
	}
	if len(deleted) != 1 || deleted[0] != "/_snapshot/apex-local/apex-20260101t000000" {
		t.Fatal(deleted)
	}
	if _, err := c.PruneSnapshots(context.Background(), "apex-local", now, 89, true); err == nil {
		t.Fatal("accepted shortened snapshot policy")
	}
}
