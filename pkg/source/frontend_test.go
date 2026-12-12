package source

import (
	"apexanalytic/internal/event"
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// SRC-03: one complete object, with all bytes accounted for before persistence.
func TestFrontendFramingAndTrustBoundary(t *testing.T) {
	const valid = `{"ID":"browser-1","Kind":"error","Timestamp":"2026-11-17T00:00:00Z","Release":"r1","Message":"trace"}`
	for _, tc := range []struct {
		name, body, method, origin, header string
		code                               int
	}{
		{"valid", valid, "POST", "https://site", "1", 204},
		{"whitespace", valid + " \r\n", "POST", "https://site", "1", 204},
		{"second-object", valid + `{}`, "POST", "https://site", "1", 400},
		{"garbage", valid + ` trailing`, "POST", "https://site", "1", 400},
		{"oversized-suffix", valid + strings.Repeat(" ", 8192), "POST", "https://site", "1", 400},
		{"unknown-tenant", strings.Replace(valid, `"ID"`, `"site_id":"evil","ID"`, 1), "POST", "https://site", "1", 400},
		{"missing-id", strings.Replace(valid, `browser-1`, "", 1), "POST", "https://site", "1", 400},
		{"timestamp", strings.Replace(valid, `2026-11-17T00:00:00Z`, "invalid", 1), "POST", "https://site", "1", 400},
		{"origin", valid, "POST", "https://foreign", "1", 403},
		{"header", valid, "POST", "https://site", "", 403},
		{"method", valid, "GET", "https://site", "1", 405},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "source.ndjson")
			l, err := Open(path, "server-site", "web", "host", "browser")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			r := httptest.NewRequest(tc.method, "/", strings.NewReader(tc.body))
			r.Header.Set("Origin", tc.origin)
			r.Header.Set("X-Apex-Telemetry", tc.header)
			w := httptest.NewRecorder()
			l.FrontendHandler("https://site").ServeHTTP(w, r)
			if w.Code != tc.code {
				t.Fatalf("status=%d want=%d", w.Code, tc.code)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if tc.code != 204 {
				if len(raw) != 0 {
					t.Fatal("rejection persisted data")
				}
				return
			}
			var e event.Event
			if err := json.Unmarshal(bytes.TrimSpace(raw), &e); err != nil {
				t.Fatal(err)
			}
			if e.SiteID != "server-site" || e.Service.Name != "web" || e.Host.ID != "host" || e.Apex.LogType != "frontend" || e.Event.ID != "browser-1" || e.Message != "trace" {
				t.Fatalf("wrong persisted content: %+v", e)
			}
		})
	}
}
