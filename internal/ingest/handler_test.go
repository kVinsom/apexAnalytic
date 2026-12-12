package ingest

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type pub struct {
	calls   int
	fail    int
	block   chan struct{}
	started chan struct{}
	once    sync.Once
}

func (p *pub) Publish(ctx context.Context, topic string, k, v []byte) error {
	p.calls++
	if p.started != nil {
		p.once.Do(func() { close(p.started) })
	}
	if p.block != nil {
		select {
		case <-p.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if p.calls == p.fail {
		return errors.New("broker down")
	}
	return nil
}

const token = "test-secret-at-least-24-bytes"

func handler(p *pub) *Handler {
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	return New(config.Config{Agents: []config.Agent{{Token: token, Site: "demo"}}, Topic: "events", DLQ: "dlq"}, p, m)
}
func valid() []byte {
	e := event.Event{SchemaVersion: 1, Timestamp: time.Now(), SiteID: "demo", Message: "ok"}
	e.Event.ID = "1"
	e.Event.Created = e.Timestamp
	e.Event.Dataset = "web"
	e.Service.Name = "web"
	e.Host.ID = "host"
	e.Apex.LogType = "access"
	e.Log.Level = "info"
	b, _ := json.Marshal(e)
	return b
}
func request(h *Handler, b []byte, auth string, encoding string) int {
	r := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(b))
	r.Header.Set("Authorization", "Bearer "+auth)
	r.Header.Set("Content-Type", "application/x-ndjson")
	r.Header.Set("Content-Encoding", encoding)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}
func TestBatchConfirmation(t *testing.T) {
	b := valid()
	batch := append(append(append([]byte{}, b...), '\n'), b...)
	p := &pub{fail: 2}
	h := handler(p)
	if got := request(h, batch, token, ""); got != 503 {
		t.Fatalf("partial publish got %d", got)
	}
	p.fail = 0
	if got := request(h, batch, token, ""); got != 204 {
		t.Fatal(got)
	}
	if p.calls != 4 {
		t.Fatal(p.calls)
	}
}
func TestPrevalidation(t *testing.T) {
	for _, tc := range []struct {
		body  []byte
		token string
		code  int
	}{{valid(), "bad", 401}, {bytes.ReplaceAll(valid(), []byte(`"demo"`), []byte(`"other"`)), token, 403}, {append(append(valid(), '\n'), []byte(`bad`)...), token, 400}, {[]byte(strings.Repeat("x", (1<<20)+1)), token, 413}} {
		p := &pub{}
		if got := request(handler(p), tc.body, tc.token, ""); got != tc.code || p.calls != 0 {
			t.Fatalf("got %d calls %d", got, p.calls)
		}
	}
}
func TestGzipBombAndSemanticDLQ(t *testing.T) {
	var b bytes.Buffer
	g := gzip.NewWriter(&b)
	_, _ = g.Write([]byte(strings.Repeat("x", 2<<20)))
	_ = g.Close()
	p := &pub{}
	h := handler(p)
	if got := request(h, b.Bytes(), token, "gzip"); got != 413 {
		t.Fatal(got)
	}
	if got := request(h, []byte(`{"site_id":"demo","schema_version":99}`), token, ""); got != 204 || p.calls != 1 {
		t.Fatal(got, p.calls)
	}
}
func TestWaitsForConfirmation(t *testing.T) {
	p := &pub{block: make(chan struct{}), started: make(chan struct{})}
	h := handler(p)
	done := make(chan int, 1)
	go func() { done <- request(h, valid(), token, "") }()
	<-p.started
	select {
	case <-done:
		t.Fatal("ack before confirmation")
	default:
	}
	close(p.block)
	if <-done != 204 {
		t.Fatal("missing ack")
	}
}

type gatedPublisher struct {
	started chan struct{}
	release chan struct{}
}

func (p gatedPublisher) Publish(ctx context.Context, _ string, _, _ []byte) error {
	p.started <- struct{}{}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func TestSiteAdmissionIsolationAndRelease(t *testing.T) {
	p := gatedPublisher{make(chan struct{}, 3), make(chan struct{})}
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	otherToken := token + "other"
	h := New(config.Config{Agents: []config.Agent{{Token: token, Site: "demo"}, {Token: otherToken, Site: "other"}}}, p, m)
	results := make(chan int, 3)
	for i := 0; i < 2; i++ {
		go func() { results <- request(h, valid(), token, "") }()
		<-p.started
	}
	if got := request(h, valid(), token, ""); got != 429 {
		t.Fatal("site quota", got)
	}
	go func() {
		results <- request(h, bytes.ReplaceAll(valid(), []byte(`"demo"`), []byte(`"other"`)), otherToken, "")
	}()
	<-p.started
	close(p.release)
	for i := 0; i < 3; i++ {
		if <-results != 204 {
			t.Fatal("protected source starved")
		}
	}
	if len(h.slots) != 0 || len(h.agents[0].slots) != 0 || len(h.agents[1].slots) != 0 {
		t.Fatal("admission budget leaked")
	}
}
