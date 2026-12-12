package event

import (
	"bytes"
	"encoding/json"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPublishedSchemaAndErrorClasses(t *testing.T) {
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	schema, err := compiler.Compile("../../schemas/event-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range fixturePaths() {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err = schema.Validate(value); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	base := Fixture()
	raw, _ := json.Marshal(base)
	var value map[string]any
	_ = json.Unmarshal(raw, &value)
	invalid := []struct {
		name   string
		raw    []byte
		reason string
	}{{"malformed", []byte(`{"broken":`), "invalid_json"}, {"unsupported", bytes.Replace(raw, []byte(`"schema_version":1`), []byte(`"schema_version":99`), 1), "unsupported_schema"}, {"oversized", []byte(strings.Repeat(" ", MaxBytes+1)), "event_too_large"}, {"missing", []byte(`{"schema_version":1}`), "missing_field"}, {"unknown", append([]byte(`{"unknown":1,`), raw[1:]...), "invalid_envelope"}}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.raw); err == nil || err.Error() != tc.reason {
				t.Fatal(err)
			}
		})
	}
	for _, offset := range []time.Duration{-31 * 24 * time.Hour, 6 * time.Minute} {
		e := Fixture()
		e.Timestamp = time.Now().Add(offset)
		if Wrap(e, time.Now()).Timely(time.Now()) {
			t.Fatal("clock/retention policy bypass")
		}
	}
	delete(value, "message")
	if schema.Validate(value) == nil {
		t.Fatal("published schema permits missing message")
	}
}
