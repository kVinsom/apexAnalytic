package source

import (
	"encoding/json"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// FrontendHandler derives identity at the site backend and never exposes agent credentials.
func (l *Logger) FrontendHandler(origin string) http.Handler {
	type bucket struct {
		mu     sync.Mutex
		last   time.Time
		tokens float64
	}
	var limits [64]bucket
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			http.Error(w, "method", 405)
			return
		}
		if r.Header.Get("Origin") != origin || r.Header.Get("X-Apex-Telemetry") != "1" {
			http.Error(w, "origin", 403)
			return
		}
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		h := fnv.New32a()
		_, _ = h.Write([]byte(ip))
		b := &limits[h.Sum32()%64]
		b.mu.Lock()
		now := time.Now()
		if b.last.IsZero() {
			b.tokens = 10
		}
		b.tokens = min(10, b.tokens+now.Sub(b.last).Seconds()*2)
		b.last = now
		allowed := b.tokens >= 1
		if allowed {
			b.tokens--
		}
		b.mu.Unlock()
		if !allowed {
			http.Error(w, "rate limited", 429)
			return
		}
		var body struct{ ID, Kind, Timestamp, Release, Message string }
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if err := d.Decode(&body); err != nil {
			http.Error(w, "invalid event", 400)
			return
		}
		if err := d.Decode(new(any)); err != io.EOF {
			http.Error(w, "invalid event", 400)
			return
		}
		ts, err := time.Parse(time.RFC3339Nano, body.Timestamp)
		if err != nil || len(body.ID) > 128 || body.ID == "" || len(body.Message) > 4096 {
			http.Error(w, "invalid event", 400)
			return
		}
		if _, err = l.Write(Input{ID: body.ID, Kind: "frontend", Level: "error", Message: body.Message, Occurred: ts, Attributes: map[string]any{"release": body.Release, "error_kind": body.Kind}}); err != nil {
			http.Error(w, "persistence unavailable", 503)
			return
		}
		w.WriteHeader(204)
	})
}
