package source

import (
	"apexanalytic/internal/event"
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPersistedIdentityRedactionAndCategories(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.ndjson")
	l, err := Open(path, "demo", "web", "host", "web")
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, kind := range []string{"access", "application", "frontend", "infrastructure", "security", "audit"} {
		id, err := l.Write(Input{Kind: kind, Level: "info", Message: "Bearer abc.def password=secret\n世界", RequestID: "one-request", Attributes: map[string]any{"password": "secret", "nested": map[string]any{"token": "hidden"}}})
		if err != nil || ids[id] {
			t.Fatal(id, err)
		}
		ids[id] = true
	}
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	count := 0
	for s.Scan() {
		for _, secret := range []string{"abc.def", "secret", "hidden"} {
			if strings.Contains(s.Text(), secret) {
				t.Fatalf("persisted secret %q", secret)
			}
		}
		e, err := event.Parse(s.Bytes())
		if err != nil || !ids[e.Event.ID] {
			t.Fatal(err)
		}
		var attrs map[string]any
		if json.Unmarshal(s.Bytes(), &attrs) != nil {
			t.Fatal("invalid json")
		}
		count++
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 6 {
		t.Fatal(count)
	}
	if _, err = l.Write(Input{Kind: "application", Level: "info", Message: "valid after close"}); err == nil || err.Error() != "source logger closed" {
		t.Fatal("closed source accepted")
	}
}
