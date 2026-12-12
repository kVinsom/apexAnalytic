package event

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const MaxBytes = 65536

// Go's canonical JSON may expand one wire byte to a six-byte escape.
// The extra space covers normalized timestamps and envelope metadata.
const maxCanonicalBytes = 6*MaxBytes + 64
const MaxStoredBytes = maxCanonicalBytes + 4096

var dataset = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

type Event struct {
	SchemaVersion int       `json:"schema_version"`
	Timestamp     time.Time `json:"@timestamp"`
	SiteID        string    `json:"site_id"`
	Service       struct {
		Name string `json:"name"`
	} `json:"service"`
	Host struct {
		ID string `json:"id"`
	} `json:"host"`
	Event struct {
		ID      string    `json:"id"`
		Created time.Time `json:"created"`
		Dataset string    `json:"dataset"`
	} `json:"event"`
	Apex struct {
		LogType string `json:"log_type"`
	} `json:"apex"`
	Log struct {
		Level string `json:"level"`
	} `json:"log"`
	Message    string         `json:"message"`
	RequestID  string         `json:"request_id,omitempty"`
	TraceID    string         `json:"trace_id,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}
type Envelope struct {
	Version     int       `json:"version"`
	Event       Event     `json:"event"`
	ID          string    `json:"id"`
	Fingerprint string    `json:"fingerprint"`
	Index       string    `json:"index"`
	Received    time.Time `json:"received"`
	ReplayCount int       `json:"replay_count,omitempty"`
}
type DeadLetter struct {
	SourceSite  string    `json:"source_site"`
	Version     int       `json:"version"`
	Reason      string    `json:"reason"`
	Failed      time.Time `json:"failed"`
	Original    *Envelope `json:"original,omitempty"`
	RawHash     string    `json:"raw_hash,omitempty"`
	Topic       string    `json:"topic,omitempty"`
	Partition   int32     `json:"partition"`
	Offset      int64     `json:"offset"`
	ReplayCount int       `json:"replay_count"`
}

func Hash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func Parse(raw []byte) (Event, error) {
	return parse(raw, MaxBytes)
}

func parse(raw []byte, maxBytes int) (Event, error) {
	var e Event
	if !utf8.Valid(raw) {
		return e, errors.New("invalid_utf8")
	}
	if len(raw) > maxBytes {
		return e, errors.New("event_too_large")
	}
	check := json.NewDecoder(bytes.NewReader(raw))
	check.UseNumber()
	if err := unique(check, 0); err != nil {
		return e, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var tree any
	if err := d.Decode(&tree); err != nil {
		return e, errors.New("invalid_json")
	}
	if d.Decode(new(any)) != io.EOF {
		return e, errors.New("trailing_json")
	}
	fields := 0
	if err := bounds(tree, 0, &fields); err != nil {
		return e, err
	}
	root, ok := tree.(map[string]any)
	if !ok {
		return e, errors.New("invalid_envelope")
	}
	if !exactFields(root, eventFields) {
		return e, errors.New("invalid_envelope")
	}
	for _, key := range []string{"schema_version", "@timestamp", "site_id", "service", "host", "event", "apex", "log", "message"} {
		if root[key] == nil {
			return e, errors.New("missing_field")
		}
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	d.UseNumber()
	if err := d.Decode(&e); err != nil {
		return e, errors.New("invalid_envelope")
	}
	if e.SchemaVersion != 1 {
		return e, errors.New("unsupported_schema")
	}
	if e.Timestamp.IsZero() || e.Event.Created.IsZero() {
		return e, errors.New("missing_timestamp")
	}
	for _, v := range []string{e.SiteID, e.Event.ID, e.Service.Name, e.Host.ID, e.Log.Level} {
		if len(v) == 0 || len(v) > 128 {
			return e, errors.New("invalid_required_field")
		}
	}
	if !dataset.MatchString(e.Event.Dataset) || len(e.Message) > 32768 || len(e.RequestID) > 128 || len(e.TraceID) > 128 {
		return e, errors.New("invalid_field")
	}
	switch e.Apex.LogType {
	case "access", "application", "frontend", "infrastructure", "security", "audit":
	default:
		return e, errors.New("invalid_log_type")
	}
	// Secrets must be redacted before persistence, including quarantine.
	if sensitive(tree) {
		return e, errors.New("sensitive_field")
	}
	e.Timestamp = e.Timestamp.UTC()
	e.Event.Created = e.Event.Created.UTC()
	if e.Timestamp.Year() < 0 || e.Timestamp.Year() > 9999 ||
		e.Event.Created.Year() < 0 || e.Event.Created.Year() > 9999 {
		return e, errors.New("invalid_timestamp")
	}
	if e.Attributes != nil {
		e.Attributes = normalize(e.Attributes).(map[string]any)
	}
	return e, nil
}

type fields map[string]fields

var eventFields = fields{
	"schema_version": nil, "@timestamp": nil, "site_id": nil,
	"service": {"name": nil}, "host": {"id": nil},
	"event": {"id": nil, "created": nil, "dataset": nil},
	"apex":  {"log_type": nil}, "log": {"level": nil},
	"message": nil, "request_id": nil, "trace_id": nil, "attributes": nil,
}

func exactFields(object map[string]any, allowed fields) bool {
	for name, value := range object {
		children, ok := allowed[name]
		if !ok {
			return false
		}
		if nested, ok := value.(map[string]any); ok && children != nil && !exactFields(nested, children) {
			return false
		}
	}
	return true
}

// Reject ambiguous JSON before either scope validation or canonicalization.
func unique(d *json.Decoder, depth int) error {
	if depth > 8 {
		return errors.New("excessive_depth")
	}
	t, err := d.Token()
	if err != nil {
		return errors.New("invalid_json")
	}
	if delim, ok := t.(json.Delim); ok {
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return errors.New("invalid_json")
				}
				key, ok := k.(string)
				if !ok || seen[key] {
					return errors.New("duplicate_field")
				}
				seen[key] = true
				if err := unique(d, depth+1); err != nil {
					return err
				}
			}
		case '[':
			for d.More() {
				if err := unique(d, depth+1); err != nil {
					return err
				}
			}
		default:
			return errors.New("invalid_json")
		}
		if _, err := d.Token(); err != nil {
			return errors.New("invalid_json")
		}
	}
	return nil
}

func normalize(v any) any {
	switch x := v.(type) {
	case json.Number:
		n, _ := x.Int64()
		return n
	case map[string]any:
		for k, n := range x {
			x[k] = normalize(n)
		}
	case []any:
		for k, n := range x {
			x[k] = normalize(n)
		}
	}
	return v
}
func bounds(v any, depth int, fields *int) error {
	if depth > 8 {
		return errors.New("excessive_depth")
	}
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			*fields++
			if *fields > 128 || len(k) > 128 {
				return errors.New("excessive_fields")
			}
			if err := bounds(x, depth+1, fields); err != nil {
				return err
			}
		}
	case []any:
		if len(t) > 128 {
			return errors.New("excessive_array")
		}
		for _, x := range t {
			if err := bounds(x, depth+1, fields); err != nil {
				return err
			}
		}
	case json.Number:
		n, err := t.Int64()
		if err != nil || n > 9007199254740991 || n < -9007199254740991 {
			return errors.New("invalid_number")
		}
	case string:
		if len(t) > 32768 {
			return errors.New("string_too_large")
		}
	}
	return nil
}
func sensitive(v any) bool {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			switch strings.ToLower(k) {
			case "password", "token", "authorization", "cookie", "secret":
				return true
			}
			if sensitive(x) {
				return true
			}
		}
	case []any:
		for _, x := range t {
			if sensitive(x) {
				return true
			}
		}
	}
	return false
}
func Wrap(e Event, now time.Time) Envelope {
	b, _ := json.Marshal(e)
	key, _ := json.Marshal([]string{e.SiteID, e.Event.Dataset, e.Event.ID})
	return Envelope{Version: 1, Event: e, ID: Hash(key), Fingerprint: Hash(b), Index: fmt.Sprintf("apex-v1-%s-%s", e.Event.Dataset, e.Timestamp.UTC().Format("2006.01.02")), Received: now.UTC()}
}
func (e Envelope) Validate() error {
	b, err := json.Marshal(e.Event)
	if err != nil {
		return err
	}
	p, err := parse(b, maxCanonicalBytes)
	if err != nil {
		return err
	}
	w := Wrap(p, e.Received)
	if e.Version != 1 || e.ID != w.ID || e.Fingerprint != w.Fingerprint || e.Index != w.Index {
		return errors.New("invalid_stored_envelope")
	}
	return nil
}
func (e Envelope) Timely(now time.Time) bool {
	return !e.Event.Timestamp.Before(now.Add(-30*24*time.Hour)) && !e.Event.Timestamp.After(now.Add(5*time.Minute))
}
