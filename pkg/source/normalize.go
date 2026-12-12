package source

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Normalize uses native IDs/cursors. Docker callers must preserve the file
// identity and byte offset across rename/create rotation and source rereading.
func Normalize(kind string, raw []byte, fileID string, offset int64) (Input, error) {
	in := Input{Kind: "infrastructure", Level: "info"}
	switch kind {
	case "access":
		var r struct {
			Timestamp string `json:"timestamp"`
			EventID   string `json:"event_id"`
			Status    int    `json:"status"`
			Method    string `json:"method"`
			Path      string `json:"path"`
			RequestID string `json:"request_id"`
			Duration  string `json:"duration_seconds"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return in, err
		}
		ts, err := time.Parse(time.RFC3339Nano, r.Timestamp)
		if err != nil {
			return in, err
		}
		duration, err := time.ParseDuration(r.Duration + "s")
		if err != nil || duration < 0 {
			return in, errors.New("invalid access duration")
		}
		u, err := url.ParseRequestURI(r.Path)
		if err != nil || r.EventID == "" || r.Status < 100 || r.Status > 599 {
			return in, errors.New("invalid access record")
		}
		in.ID = r.EventID
		in.Kind = "access"
		in.Occurred = ts
		in.RequestID = r.RequestID
		in.Message = fmt.Sprintf("%s %s %d", r.Method, u.Path, r.Status)
		in.Attributes = map[string]any{"http_method": r.Method, "http_status": r.Status, "route": u.Path, "duration_ns": int64(duration)}
	case "journald":
		var r map[string]json.RawMessage
		if err := json.Unmarshal(raw, &r); err != nil {
			return in, err
		}
		read := func(k string) string { var v string; _ = json.Unmarshal(r[k], &v); return v }
		cursor := read("__CURSOR")
		micros, err := strconv.ParseInt(read("__REALTIME_TIMESTAMP"), 10, 64)
		if cursor == "" || err != nil {
			return in, errors.New("journal cursor and source time required")
		}
		in.ID = cursor
		if len(in.ID) > 128 {
			h := sha256.Sum256([]byte(cursor))
			in.ID = hex.EncodeToString(h[:])
		}
		in.Occurred = time.UnixMicro(micros).UTC()
		in.Message = read("MESSAGE")
		in.Attributes = map[string]any{"systemd_unit": read("_SYSTEMD_UNIT")}
	case "docker":
		if fileID == "" || offset < 0 {
			return in, errors.New("durable Docker file identity/offset required")
		}
		var r struct{ Log, Stream, Time string }
		if err := json.Unmarshal(raw, &r); err != nil {
			return in, err
		}
		ts, err := time.Parse(time.RFC3339Nano, r.Time)
		if err != nil {
			return in, err
		}
		h := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", fileID, offset)))
		in.ID = hex.EncodeToString(h[:])
		in.Occurred = ts
		in.Message = strings.TrimSuffix(r.Log, "\n")
		in.Attributes = map[string]any{"stream": r.Stream, "source_file_id": fileID, "source_offset": offset}
	default:
		return in, errors.New("unsupported source normalizer")
	}
	return in, nil
}
