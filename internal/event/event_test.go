package event

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func Fixture() Event {
	e := Event{SchemaVersion: 1, Timestamp: time.Now().UTC().Truncate(time.Second), SiteID: "demo", Message: "hello 世界\ntrace"}
	e.Event.ID = "id-1"
	e.Event.Dataset = "app"
	e.Event.Created = e.Timestamp
	e.Service.Name = "web"
	e.Host.ID = "host"
	e.Apex.LogType = "application"
	e.Log.Level = "info"
	return e
}
func TestIdentityAndContract(t *testing.T) {
	e := Fixture()
	b, _ := json.Marshal(e)
	parsed, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	a := Wrap(parsed, time.Now())
	z := Wrap(parsed, time.Now().Add(time.Hour))
	if a.ID != z.ID || a.Index != z.Index || a.Fingerprint != z.Fingerprint {
		t.Fatal("delivery metadata changed identity")
	}
	e.Event.ID = "id-2"
	if Wrap(e, time.Now()).ID == a.ID {
		t.Fatal("same message collapsed")
	}
	if err = a.Validate(); err != nil {
		t.Fatal(err)
	}
	a.Event.Message = "changed"
	if a.Validate() == nil {
		t.Fatal("tampered envelope passed")
	}
}
func TestLimitsAndSecrets(t *testing.T) {
	e := Fixture()
	for _, attrs := range []map[string]any{{"password": "secret"}, {"n": 1.2}, {"n": json.Number("9007199254740992")}} {
		e.Attributes = attrs
		b, _ := json.Marshal(e)
		if _, err := Parse(b); err == nil {
			t.Fatalf("accepted %v", attrs)
		}
	}
}

func TestDuplicateKeysAndCanonicalNumbers(t *testing.T) {
	e := Fixture()
	raw, _ := json.Marshal(e)
	raw = append([]byte(`{"site_id":"wrong",`), raw[1:]...)
	if _, err := Parse(raw); err == nil {
		t.Fatal("ambiguous keys accepted")
	}
	e.Attributes = map[string]any{"number": json.Number("-0")}
	b, _ := json.Marshal(e)
	a, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	e.Attributes = map[string]any{"number": 0}
	b, _ = json.Marshal(e)
	z, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if Wrap(a, time.Now()).Fingerprint != Wrap(z, time.Now()).Fingerprint {
		t.Fatal("noncanonical integral zero")
	}
}
func TestFixtures(t *testing.T) {
	for _, p := range fixturePaths() {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = Parse(raw); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
}

func fixturePaths() []string {
	var paths []string
	for _, category := range []string{"access", "application", "frontend", "infrastructure", "security", "audit"} {
		paths = append(paths, filepath.Join("..", "..", "fixtures", category+".ndjson"))
	}
	return paths
}
func FuzzParse(f *testing.F) {
	b, _ := json.Marshal(Fixture())
	f.Add(b)
	f.Add([]byte(`{"a":[[[null]]]}`))
	f.Add(literalEvent(Fixture(), strings.Repeat("<", 32768)))
	f.Fuzz(func(t *testing.T, b []byte) {
		e, err := Parse(b)
		if err == nil {
			if err := Wrap(e, time.Now()).Validate(); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func literalEvent(e Event, message string) []byte {
	e.Message = "literal-placeholder"
	raw, _ := json.Marshal(e)
	return bytes.Replace(raw, []byte(e.Message), []byte(message), 1)
}

func TestCanonicalExpansionAndExactFields(t *testing.T) {
	for _, value := range []string{"<", ">", "&", "\u2028", "\u2029"} {
		message := strings.Repeat(value, 32768/len(value))
		e, err := Parse(literalEvent(Fixture(), message))
		if err != nil || e.Message != message {
			t.Fatalf("wire event failed: %v", err)
		}
		wrapped := Wrap(e, time.Now())
		body, _ := json.Marshal(wrapped)
		if len(body) > MaxStoredBytes || wrapped.Validate() != nil {
			t.Fatalf("stored representation rejected: %d bytes, %v", len(body), wrapped.Validate())
		}
	}
	raw, _ := json.Marshal(Fixture())
	for _, pair := range [][2]string{
		{`"name":"web"`, `"name":"web","Name":"overwritten"`},
		{`"name":"web"`, `"Name":"web"`},
		{`"site_id":"demo"`, `"site_id":"demo","Site_ID":"demo"`},
	} {
		if _, err := Parse(bytes.Replace(raw, []byte(pair[0]), []byte(pair[1]), 1)); err == nil {
			t.Fatal("accepted case alias", pair)
		}
	}
	e := Fixture()
	e.Attributes = map[string]any{"Name": "upper", "name": "lower"}
	raw, _ = json.Marshal(e)
	if got, err := Parse(raw); err != nil || len(got.Attributes) != 2 {
		t.Fatal("attribute spelling was changed", got.Attributes, err)
	}
}

func BenchmarkParse(b *testing.B) {
	raw, _ := json.Marshal(Fixture())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Parse(raw); err != nil {
			b.Fatal(err)
		}
	}
}
