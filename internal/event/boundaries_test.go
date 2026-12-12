package event

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// EVT-01: valid neighbors isolate each byte/count limit from other constraints.
func TestExactParserBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limit  int
		mutate func(*Event, int)
		reason string
	}{
		{"message", 32768, func(e *Event, n int) { e.Message = strings.Repeat("a", n) }, "string_too_large"},
		{"id", 128, func(e *Event, n int) { e.Event.ID = strings.Repeat("a", n) }, "invalid_required_field"},
		{"utf8-id-bytes", 128, func(e *Event, n int) { e.Event.ID = strings.Repeat("é", n/2) + strings.Repeat("a", n%2) }, "invalid_required_field"},
		{"key", 128, func(e *Event, n int) { e.Attributes = map[string]any{strings.Repeat("k", n): true} }, "excessive_fields"},
		{"array", 128, func(e *Event, n int) { e.Attributes = map[string]any{"items": make([]any, n)} }, "excessive_array"},
		// Baseline has 16 fields plus the attributes key; 111 additional fields reach 128.
		{"fields", 111, func(e *Event, n int) {
			e.Attributes = map[string]any{}
			for i := 0; i < n; i++ {
				e.Attributes[fmt.Sprint(i)] = true
			}
		}, "excessive_fields"},
	} {
		for _, delta := range []int{-1, 0, 1} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, delta), func(t *testing.T) {
				e := Fixture()
				tc.mutate(&e, tc.limit+delta)
				b, err := json.Marshal(e)
				if err != nil {
					t.Fatal(err)
				}
				_, err = Parse(b)
				if delta <= 0 && err != nil {
					t.Fatal(err)
				}
				if delta > 0 && (err == nil || err.Error() != tc.reason) {
					t.Fatalf("want %s, got %v", tc.reason, err)
				}
			})
		}
	}
	for _, n := range []int{MaxBytes - 1, MaxBytes, MaxBytes + 1} {
		t.Run(fmt.Sprintf("serialized/%d", n), func(t *testing.T) {
			b, _ := json.Marshal(Fixture())
			b = append(b, []byte(strings.Repeat(" ", n-len(b)))...)
			_, err := Parse(b)
			if (err == nil) != (n <= MaxBytes) {
				t.Fatal(n, err)
			}
		})
	}
}

func TestRawFramingAndNumbers(t *testing.T) {
	base, _ := json.Marshal(Fixture())
	for _, suffix := range []string{" {}", " trailing", "\nnull"} {
		if _, err := Parse(append(append([]byte{}, base...), suffix...)); err == nil {
			t.Fatal("trailing input accepted", suffix)
		}
	}
	for _, raw := range []string{`{"x":1,"x":2}`, `{"a":{"x":1,"\u0078":2}}`, `{"a":[{"x":1,"x":2}]}`} {
		if _, err := Parse([]byte(raw)); err == nil || err.Error() != "duplicate_field" {
			t.Fatal(raw, err)
		}
	}
	for _, n := range []string{"9007199254740990", "9007199254740991", "-9007199254740991", "9007199254740992", "-9007199254740992", "1.0", "1e0"} {
		e := Fixture()
		e.Attributes = map[string]any{"n": json.Number(n)}
		b, _ := json.Marshal(e)
		_, err := Parse(b)
		want := n == "9007199254740990" || n == "9007199254740991" || n == "-9007199254740991"
		if (err == nil) != want {
			t.Fatal(n, err)
		}
	}
	invalid := append(append([]byte{}, base...), 0xff)
	if _, err := Parse(invalid); err == nil || err.Error() != "invalid_utf8" {
		t.Fatal(err)
	}
}

// EVT-03: exact retention/future edges and UTC routing remain stable on retries.
func TestTimelyEdgesAndUTCRouting(t *testing.T) {
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		at   time.Time
		want bool
	}{{now.Add(-30 * 24 * time.Hour), true}, {now.Add(-30*24*time.Hour - time.Nanosecond), false}, {now.Add(5 * time.Minute), true}, {now.Add(5*time.Minute + time.Nanosecond), false}} {
		e := Fixture()
		e.Timestamp = tc.at
		if got := Wrap(e, now).Timely(now); got != tc.want {
			t.Fatal(tc, got)
		}
	}
	e := Fixture()
	e.Timestamp = time.Date(2024, 3, 1, 0, 30, 0, 0, time.FixedZone("east", 3600))
	e.Event.Created = e.Timestamp
	raw, _ := json.Marshal(e)
	p, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	a, b := Wrap(p, now), Wrap(p, now.Add(24*time.Hour))
	if a.Index != "apex-v1-app-2024.02.29" || a.Index != b.Index || a.ID != b.ID || a.Fingerprint != b.Fingerprint {
		t.Fatal(a, b)
	}
}
