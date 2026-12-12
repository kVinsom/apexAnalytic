// Package benchfixture provides versioned synthetic inputs for benchmarks only.
package benchfixture

import (
	"apexanalytic/internal/event"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

const Version = "synthetic-v1-seed-7112026"

var Now = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

func Event(kind string, size, attributes int) event.Event {
	e := event.Event{SchemaVersion: 1, Timestamp: Now, SiteID: "demo", Message: strings.Repeat("x", size)}
	e.Event.ID = "bench-id"
	e.Event.Created = Now
	e.Event.Dataset = "bench"
	e.Service.Name = "bench"
	e.Host.ID = "host"
	e.Log.Level = "info"
	e.Apex.LogType = kind
	if attributes > 0 {
		e.Attributes = map[string]any{}
		for i := 0; i < attributes; i++ {
			e.Attributes[fmt.Sprintf("field_%03d", i)] = i
		}
	}
	return e
}
func JSON(tb testing.TB, v any) []byte {
	tb.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		tb.Fatal(err)
	}
	return b
}
func Envelope(tb testing.TB, e event.Event) event.Envelope {
	tb.Helper()
	raw := JSON(tb, e)
	parsed, err := event.Parse(raw)
	if err != nil {
		tb.Fatal(err)
	}
	env := event.Wrap(parsed, Now)
	hash := func(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
	if env.ID != hash(JSON(tb, []string{e.SiteID, e.Event.Dataset, e.Event.ID})) || env.Fingerprint != hash(JSON(tb, parsed)) || env.Index != "apex-v1-"+e.Event.Dataset+"-"+e.Timestamp.UTC().Format("2006.01.02") {
		tb.Fatal("independent identity witness mismatch")
	}
	return env
}
