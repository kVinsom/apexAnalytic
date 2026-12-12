package source

import (
	"testing"
)

func TestNativeCursorRecoveryAndDistinctRepeatedMessages(t *testing.T) {
	raw := []byte(`{"log":"same message\n","stream":"stdout","time":"2026-11-16T12:00:00Z"}`)
	a, err := Normalize("docker", raw, "file-A", 10)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Normalize("docker", raw, "file-A", 10)
	if err != nil || a.ID != b.ID || a.Occurred != b.Occurred {
		t.Fatal("reread changes identity")
	}
	c, err := Normalize("docker", raw, "file-A", 20)
	if err != nil || a.ID == c.ID {
		t.Fatal("distinct repeated log collapsed")
	}
	if _, err = Normalize("docker", raw, "", 10); err == nil {
		t.Fatal("unsupported cursor guarantee silently accepted")
	}
}
func TestAccessUnitsAndQueryRedaction(t *testing.T) {
	raw := []byte(`{"timestamp":"2026-11-16T12:00:00Z","event_id":"access-1","status":200,"method":"GET","path":"/account?token=secret","request_id":"request-1","duration_seconds":"0.123"}`)
	in, err := Normalize("access", raw, "", 0)
	if err != nil || in.Attributes["duration_ns"] != int64(123000000) || in.Attributes["route"] != "/account" {
		t.Fatal(in, err)
	}
}
