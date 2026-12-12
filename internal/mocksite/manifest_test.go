package mocksite

import (
	"encoding/json"
	"testing"
	"time"
)

func TestManifestReproducesContentAndSeparatesOccurrences(t *testing.T) {
	start := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	first, err := NewManifest(18, start, start)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewManifest(18, start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(first)
	b, _ := json.Marshal(second)
	if string(a) != string(b) {
		t.Fatal("wall clock changed the manifest")
	}
	ids := map[string]bool{}
	for _, site := range first.Sites {
		related := site.occurrence("audit").Envelope.Event.RequestID
		for _, occurrence := range site.Occurrences {
			e := occurrence.Envelope
			if e.Validate() != nil || ids[e.Event.Event.ID] {
				t.Fatalf("invalid or repeated origin identity for %s/%s", site.Site, occurrence.Name)
			}
			ids[e.Event.Event.ID] = true
		}
		for _, name := range []string{"access", "order-started", "order-completed"} {
			if site.occurrence(name).Envelope.Event.RequestID != related {
				t.Fatalf("%s lost order correlation", name)
			}
		}
		if site.occurrence("rollback-audit").Index {
			t.Fatal("rolled-back audit marked searchable")
		}
	}
	if _, err := NewManifest(18, start, start.AddDate(0, 0, 31)); err == nil {
		t.Fatal("accepted a start outside the replay window")
	}
}
