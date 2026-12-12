package event

import (
	"bytes"
	"encoding/json"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"strings"
	"testing"
)

// EVT-02: these runtime-only restrictions are intentional; duplicate raw keys
// are checked separately because decoding a schema value discards them.
func TestPublishedSchemaRuntimeCompatibilityPolicy(t *testing.T) {
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	schema, err := compiler.Compile("../../schemas/event-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name            string
		change          func(*Event)
		runtime, schema bool
	}{
		{"valid", func(*Event) {}, true, true},
		{"fraction", func(e *Event) { e.Attributes = map[string]any{"n": 1.5} }, false, true},
		{"integer-range", func(e *Event) { e.Attributes = map[string]any{"n": json.Number("9007199254740992")} }, false, true},
		{"nested-secret", func(e *Event) { e.Attributes = map[string]any{"nested": map[string]any{"Token": "sentinel"}} }, false, true},
		{"utf8-byte-limit", func(e *Event) { e.Event.ID = strings.Repeat("é", 128) }, false, true},
		{"unsupported-version", func(e *Event) { e.SchemaVersion = 2 }, false, false},
		{"category", func(e *Event) { e.Apex.LogType = "unknown" }, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := Fixture()
			tc.change(&e)
			raw, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}
			_, parseErr := Parse(raw)
			value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			schemaErr := schema.Validate(value)
			if (parseErr == nil) != tc.runtime || (schemaErr == nil) != tc.schema {
				t.Fatalf("runtime=%v schema=%v", parseErr, schemaErr)
			}
		})
	}
}
