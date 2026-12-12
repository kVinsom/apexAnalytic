package replay

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// DATA-01: reject the entire selection, including a bad final record.
func TestLoadManifestValidation(t *testing.T) {
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	base := probe.Event("demo", "replay")
	base.Timestamp = now
	base.Event.Created = now
	env := event.Wrap(base, now)
	for _, mode := range []string{"valid", "no-final-newline", "empty", "hash-only", "version", "tampered", "duplicate", "outer-replayed", "inner-replayed", "expired", "future", "malformed-last", "oversized", "excess", "zero-limit"} {
		t.Run(mode, func(t *testing.T) {
			e := env
			d := event.DeadLetter{Version: 1, Original: &e}
			limit := 1
			switch mode {
			case "hash-only":
				d.Original = nil
				d.RawHash = "hash"
			case "version":
				d.Version = 2
			case "tampered":
				e.Event.Message = "changed"
			case "outer-replayed":
				d.ReplayCount = 1
			case "inner-replayed":
				e.ReplayCount = 1
			case "expired":
				e.Event.Timestamp = now.Add(-31 * 24 * time.Hour)
				e = event.Wrap(e.Event, now)
			case "future":
				e.Event.Timestamp = now.Add(6 * time.Minute)
				e = event.Wrap(e.Event, now)
			case "zero-limit":
				limit = 0
			}
			raw, err := json.Marshal(d)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "duplicate":
				raw = append(append(raw, '\n'), raw...)
				limit = 2
			case "excess":
				raw = append(append(raw, '\n'), raw...)
			case "malformed-last":
				raw = append(raw, []byte("\n{")...)
				limit = 2
			case "oversized":
				raw = []byte(strings.Repeat("x", event.MaxStoredBytes+4096))
			case "empty":
				raw = nil
			}
			if mode == "valid" {
				raw = append(raw, '\n')
			}
			path := filepath.Join(t.TempDir(), "manifest")
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			got, err := Load(path, limit, now)
			valid := mode == "valid" || mode == "no-final-newline" || mode == "empty"
			if (err == nil) != valid {
				t.Fatalf("err=%v", err)
			}
			if valid && mode != "empty" && (len(got) != 1 || got[0].Original.ID != env.ID || got[0].Original.Fingerprint != env.Fingerprint) {
				t.Fatal("changed selection")
			}
		})
	}
}
