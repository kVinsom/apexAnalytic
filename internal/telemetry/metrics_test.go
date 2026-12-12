package telemetry

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsAndProfileProtection(t *testing.T) {
	m := &Metrics{AdminToken: "admin-secret"}
	m.RequestLatency.Observe(100 * time.Millisecond)
	m.Ready.Store(true)
	r := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, r)
	body := w.Body.String()
	for _, want := range []string{"apex_request_duration_seconds_count 1", "apex_request_capacity 8", "go_goroutines"} {
		if !strings.Contains(body, want) {
			t.Fatal(want)
		}
	}
	for _, authorized := range []bool{false, true} {
		r = httptest.NewRequest("GET", "/debug/pprof/heap", nil)
		if authorized {
			r.Header.Set("Authorization", "Bearer admin-secret")
		}
		w = httptest.NewRecorder()
		m.Handler().ServeHTTP(w, r)
		if (w.Code == 200) != authorized {
			t.Fatal("profile access", w.Code)
		}
	}
}
