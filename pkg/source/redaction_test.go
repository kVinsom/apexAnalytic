package source

import (
	"apexanalytic/internal/event"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// SRC-02: inspect actual persisted bytes and preserve the caller's witness.
func TestRedactionPreservesCallerAndImmutableRetry(t *testing.T) {
	attrs := map[string]any{"Password": "key-secret-sentinel", "nested": []any{map[string]any{"ToKeN": "nested-secret-sentinel", "safe": "ordinary-value"}, "Bearer array-secret-sentinel"}}
	attrs["typed_map"] = map[string]string{"note": "Bearer typed-map-sentinel"}
	attrs["typed_slice"] = []string{"token=typed-slice-sentinel"}
	attrs["typed_struct"] = struct{ Note string }{"password=typed-struct-sentinel"}
	attrs["exact_integer"] = int64(9007199254740991)
	before, err := json.Marshal(attrs)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "events")
	l, err := Open(path, "demo", "web", "host", "app")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fixed := time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)
	in := Input{ID: "prepared-immutable-id", Kind: "application", Level: "info", Occurred: fixed, Created: fixed, RequestID: "request-1", Message: "safe line\nBearer message-secret-sentinel password=password-secret-sentinel", Attributes: attrs}
	for i := 0; i < 2; i++ {
		if id, err := l.Write(in); err != nil || id != in.ID {
			t.Fatal(id, err)
		}
	}
	after, err := json.Marshal(attrs)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("cleaning mutated caller input")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"key-secret-sentinel", "nested-secret-sentinel", "array-secret-sentinel", "message-secret-sentinel", "password-secret-sentinel", "typed-map-sentinel", "typed-slice-sentinel", "typed-struct-sentinel"} {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("persisted secret %s", secret)
		}
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if len(lines) != 2 {
		t.Fatal("wrong record count")
	}
	a, err := event.Parse(lines[0])
	if err != nil {
		t.Fatal(err)
	}
	b, err := event.Parse(lines[1])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) || a.Event.ID != in.ID || !a.Timestamp.Equal(fixed) || !a.Event.Created.Equal(fixed) || a.RequestID != in.RequestID || !bytes.Contains(raw, []byte("ordinary-value")) {
		t.Fatal("retry changed persisted immutable content")
	}
	if a.Attributes["exact_integer"] != int64(9007199254740991) {
		t.Fatal("attribute integer changed precision", a.Attributes["exact_integer"])
	}
}

func TestLoggerRejectsIncompleteTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events")
	tail := []byte(`{"schema_version":`)
	if err := os.WriteFile(path, tail, 0600); err != nil {
		t.Fatal(err)
	}
	if logger, err := Open(path, "demo", "web", "host", "app"); err == nil {
		_ = logger.Close()
		t.Fatal("continued appending to an incomplete line")
	}
	stored, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(stored, tail) {
		t.Fatal("rejected open modified the retained file", err)
	}
}

func TestLoggerStopsAfterFailedAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events")
	logger, err := Open(path, "demo", "web", "host", "app")
	if err != nil {
		t.Fatal(err)
	}
	if err := logger.file.Close(); err != nil {
		t.Fatal(err)
	}
	in := Input{ID: "id", Kind: "application", Level: "info", Message: "original"}
	if _, err := logger.Write(in); err == nil {
		t.Fatal("closed file accepted an append")
	}
	// Even if the I/O error clears, the previous write may have left a partial line.
	logger.file, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	if _, err := logger.Write(in); err == nil {
		t.Fatal("logger accepted another append without recovering the tail")
	}
}
