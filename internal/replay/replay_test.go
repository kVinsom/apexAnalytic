package replay

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

type publisher struct {
	calls  int
	err    error
	events []event.Envelope
}

func (p *publisher) Publish(_ context.Context, _ string, _ []byte, b []byte) error {
	p.calls++
	var e event.Envelope
	_ = json.Unmarshal(b, &e)
	p.events = append(p.events, e)
	return p.err
}
func TestDurableReplayLedgerAndUnknownOutcome(t *testing.T) {
	e := event.Wrap(probe.Event("demo", "replay"), time.Now())
	entries := []event.DeadLetter{{Version: 1, Original: &e}}
	p := &publisher{err: errors.New("unknown publish outcome")}
	o := Options{Operation: "incident-1", Ledger: filepath.Join(t.TempDir(), "ledger.ndjson"), Topic: "events", Critical: "audit", Interval: 10 * time.Millisecond}
	if _, err := Apply(context.Background(), p, entries, o); err == nil {
		t.Fatal("uncertain write accepted")
	}
	p.err = nil
	if n, err := Apply(context.Background(), p, entries, o); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := Apply(context.Background(), p, entries, o); err != nil || p.calls != 2 {
		t.Fatal("confirmed manifest replayed again", p.calls, err)
	}
	for _, published := range p.events {
		if published.ID != e.ID || published.Fingerprint != e.Fingerprint || published.Index != e.Index || published.ReplayCount != 1 {
			t.Fatal("replay changed immutable identity")
		}
	}
	e.Event.Message = "conflicting correction"
	e = event.Wrap(e.Event, time.Now())
	entries[0].Original = &e
	if _, err := Apply(context.Background(), p, entries, o); err == nil {
		t.Fatal("ledger content conflict ignored")
	}
}
