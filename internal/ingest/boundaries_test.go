package ingest

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// API-01 / API-02 / API-04: reject whole requests without publishing a prefix.
func TestTransportBoundariesHaveNoPartialPublication(t *testing.T) {
	var zip bytes.Buffer
	g := gzip.NewWriter(&zip)
	_, _ = g.Write(valid())
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	badChecksum := append([]byte{}, zip.Bytes()...)
	badChecksum[len(badChecksum)-8] ^= 0xff
	for _, tc := range []struct {
		name          string
		body          []byte
		encoding      string
		status, calls int
	}{
		{"LF", append(valid(), '\n'), "", 204, 1},
		{"CRLF", append(valid(), '\r', '\n'), "", 204, 1},
		{"no-terminator", valid(), "", 204, 1},
		{"blank-lines", append([]byte("\n \n"), valid()...), "", 204, 1},
		{"empty", nil, "", 400, 0},
		{"whitespace", []byte(" \n"), "", 400, 0},
		{"malformed-last", append(append(valid(), '\n'), []byte("{")...), "", 400, 0},
		{"foreign-last", append(append(valid(), '\n'), bytes.ReplaceAll(valid(), []byte(`"demo"`), []byte(`"foreign"`))...), "", 403, 0},
		{"unsupported", valid(), "br", 415, 0},
		{"gzip-valid", zip.Bytes(), "gzip", 204, 1},
		{"gzip-header", []byte{0x1f, 0x8b}, "gzip", 400, 0},
		{"gzip-truncated", zip.Bytes()[:zip.Len()-1], "gzip", 400, 0},
		{"gzip-checksum", badChecksum, "gzip", 400, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &pub{}
			h := handler(p)
			got := request(h, tc.body, token, tc.encoding)
			if got != tc.status || p.calls != tc.calls {
				t.Fatalf("status=%d publications=%d", got, p.calls)
			}
			if h.metrics.ActiveRequests.Load() != 0 || h.metrics.RequestBytes.Load() != 0 || len(h.slots) != 0 || len(h.agents[0].slots) != 0 {
				t.Fatal("admission leaked")
			}
		})
	}
	for _, n := range []int{255, 256, 257} {
		t.Run(fmt.Sprintf("records/%d", n), func(t *testing.T) {
			p := &pub{}
			body := bytes.Repeat(append(valid(), '\n'), n)
			status := request(handler(p), body, token, "")
			if n <= 256 {
				if status != 204 || p.calls != n {
					t.Fatal(status, p.calls)
				}
			} else if status != 413 || p.calls != 0 {
				t.Fatal(status, p.calls)
			}
		})
	}
}

// API-05: hold all eight global slots using four sites, then test release.
func TestGlobalAdmissionSaturationAndCancellation(t *testing.T) {
	p := gatedPublisher{make(chan struct{}, 8), make(chan struct{})}
	metrics := &telemetry.Metrics{}
	metrics.Ready.Store(true)
	cfg := config.Config{}
	for i := 0; i < 5; i++ {
		cfg.Agents = append(cfg.Agents, config.Agent{Token: fmt.Sprintf("%s%d", token, i), Site: fmt.Sprintf("site%d", i)})
	}
	h := New(cfg, p, metrics)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	results := make(chan int, 8)
	launched := 0
	defer func() {
		cancel()
		for i := 0; i < launched; i++ {
			select {
			case code := <-results:
				if code != 503 {
					t.Errorf("canceled request status %d", code)
				}
			case <-time.After(time.Second):
				t.Error("request did not finish")
				return
			}
		}
		if metrics.ActiveRequests.Load() != 0 || metrics.RequestBytes.Load() != 0 || len(h.slots) != 0 {
			t.Error("cancellation leaked admission")
		}
		for _, a := range h.agents {
			if len(a.slots) != 0 {
				t.Error("site admission leaked")
			}
		}
	}()
	for i := 0; i < 8; i++ {
		site := i / 2
		r := httptest.NewRequest("POST", "/v1/events", strings.NewReader(strings.ReplaceAll(string(valid()), `"demo"`, fmt.Sprintf(`"site%d"`, site)))).WithContext(ctx)
		r.Header.Set("Authorization", fmt.Sprintf("Bearer %s%d", token, site))
		r.Header.Set("Content-Type", "application/x-ndjson")
		go func() { w := httptest.NewRecorder(); h.ServeHTTP(w, r); results <- w.Code }()
		launched++
		select {
		case <-p.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if metrics.ActiveRequests.Load() != 8 || metrics.RequestBytes.Load() != 8<<20 {
		t.Fatal("global budget not observed")
	}
	r := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(valid()))
	r.Header.Set("Authorization", "Bearer "+token+"4")
	r.Header.Set("Content-Type", "application/x-ndjson")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 429 || w.Header().Get("Retry-After") == "" || len(h.agents[4].slots) != 0 {
		t.Fatal("global rejection leaked site slot", w.Code)
	}
	cancel()
}

type capturePublisher []Publication

func (p *capturePublisher) Publish(_ context.Context, topic string, key, value []byte) error {
	*p = append(*p, Publication{topic, bytes.Clone(key), bytes.Clone(value)})
	return nil
}

// API-03: independently inspect normal/audit/hash-only quarantine dispositions.
func TestMixedBatchDispositions(t *testing.T) {
	p := capturePublisher{}
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	h := New(config.Config{Agents: []config.Agent{{Token: token, Site: "demo"}}, Topic: "events", Critical: "audit", DLQ: "dlq"}, &p, m)
	ordinary := valid()
	audit := bytes.ReplaceAll(valid(), []byte(`"access"`), []byte(`"audit"`))
	invalid := []byte(`{"site_id":"demo","password":"unique-secret-sentinel"}`)
	body := bytes.Join([][]byte{ordinary, audit, invalid}, []byte("\n"))
	if got := request(h, body, token, ""); got != 204 || len(p) != 3 {
		t.Fatal(got, len(p))
	}
	for i, topic := range []string{"events", "audit", "dlq"} {
		if p[i].Topic != topic {
			t.Fatal(p[i].Topic, topic)
		}
	}
	for i, raw := range [][]byte{ordinary, audit} {
		var got event.Envelope
		if err := json.Unmarshal(p[i].Value, &got); err != nil {
			t.Fatal(err)
		}
		e, err := event.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		want := event.Wrap(e, time.Time{})
		if got.Validate() != nil || got.ID != want.ID || got.Fingerprint != want.Fingerprint || got.Index != want.Index || string(p[i].Key) != want.ID {
			t.Fatal("wrong immutable publication")
		}
	}
	var d event.DeadLetter
	if err := json.Unmarshal(p[2].Value, &d); err != nil {
		t.Fatal(err)
	}
	if d.RawHash != event.Hash(invalid) || d.SourceSite != "demo" || d.Reason == "" || d.Original != nil || bytes.Contains(p[2].Value, []byte("unique-secret-sentinel")) {
		t.Fatal("unsafe quarantine", d)
	}
}
