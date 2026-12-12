package main

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/oracle"
	"bufio"
	"compress/gzip"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// LOAD-01 / LOAD-02: completed measurement is insufficient for success.
func TestMeasurementRequiresWorkAndConservedEvidence(t *testing.T) {
	base := report{Offered: 12, Attempted: 10, Accepted: 8, Rejected: 2, DefinitelyRejected: 1, Uncertain: 1, GeneratorDropped: 2, Reconciliation: oracle.Result{Expected: 8, Indexed: 8}}
	for _, tc := range []struct {
		name   string
		change func(*report)
		want   bool
	}{
		{"valid", func(*report) {}, true},
		{"all-rejected", func(r *report) {
			r.Accepted = 0
			r.Rejected = 10
			r.DefinitelyRejected = 10
			r.Uncertain = 0
			r.Reconciliation = oracle.Result{}
		}, false},
		{"no-work", func(r *report) { *r = report{} }, false},
		{"offered-gap", func(r *report) { r.Offered++ }, false},
		{"attempt-gap", func(r *report) { r.Attempted++ }, false},
		{"rejection-gap", func(r *report) { r.Uncertain++ }, false},
		{"missing-ledger", func(r *report) { r.Reconciliation.Expected-- }, false},
		{"pending", func(r *report) { r.Reconciliation.Indexed--; r.Reconciliation.Pending++ }, false},
		{"corrupt", func(r *report) { r.Reconciliation.Indexed--; r.Reconciliation.Corrupt++ }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := base
			tc.change(&r)
			if err := r.validateMeasurement(); (err == nil) != tc.want {
				t.Fatal(err)
			}
		})
	}
}

// R01: exercise the actual command wiring, not only the report predicate.
func TestAllRejectedMeasurementReturnsFailure(t *testing.T) {
	dir := t.TempDir()
	ledger := filepath.Join(dir, "accepted.ndjson")
	var checked sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checked.Do(func() {
			reader, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			defer reader.Close()
			line := bufio.NewScanner(reader)
			if !line.Scan() {
				t.Error("first request did not carry an event")
				return
			}
			e, err := event.Parse(line.Bytes())
			if err != nil {
				t.Error(err)
				return
			}
			wrapped := event.Wrap(e, e.Timestamp)
			file, err := os.Open(ledger + ".generated.ndjson")
			if err != nil {
				t.Error(err)
				return
			}
			defer file.Close()
			var record oracle.Record
			if err := json.NewDecoder(file).Decode(&record); err != nil {
				t.Error("witness missing when receiver got the event", err)
				return
			}
			if record.ID != wrapped.ID || record.Index != wrapped.Index || record.Fingerprint != wrapped.Fingerprint {
				t.Errorf("persisted witness differs from dispatched event: %+v", record)
			}
		})
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	oldFlags, oldArgs := flag.CommandLine, os.Args
	t.Cleanup(func() { flag.CommandLine, os.Args = oldFlags, oldArgs })
	flag.CommandLine = flag.NewFlagSet("loadtest", flag.ContinueOnError)
	output := filepath.Join(dir, "report.json")
	os.Args = []string{"loadtest", "-url", srv.URL, "-es", srv.URL, "-rate", "1000", "-duration", "100ms", "-batch", "1", "-workers", "1", "-ledger", ledger, "-report", output}
	if err := run(); err == nil {
		t.Fatal("all-rejected workload returned success")
	}
	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var r report
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	if r.Attempted == 0 || r.Accepted != 0 || r.DefinitelyRejected != r.Attempted || r.Error == "" {
		t.Fatalf("incomplete rejection evidence: %+v", r)
	}
}
