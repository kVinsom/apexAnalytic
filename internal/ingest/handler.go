package ingest

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/event"
	"apexanalytic/internal/telemetry"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

type Publisher interface {
	Publish(context.Context, string, []byte, []byte) error
}
type Publication struct {
	Topic      string
	Key, Value []byte
}
type BatchPublisher interface {
	PublishBatch(context.Context, []Publication) error
}
type agent struct {
	config.Agent
	slots chan struct{}
}
type Handler struct {
	pub     Publisher
	c       config.Config
	agents  []agent
	slots   chan struct{}
	metrics *telemetry.Metrics
}

func New(c config.Config, p Publisher, m *telemetry.Metrics) *Handler {
	h := &Handler{pub: p, c: c, metrics: m, slots: make(chan struct{}, 8)}
	bySite := map[string]chan struct{}{}
	for _, a := range c.Agents {
		if bySite[a.Site] == nil {
			bySite[a.Site] = make(chan struct{}, 2)
		}
		h.agents = append(h.agents, agent{a, bySite[a.Site]})
	}
	return h
}
func take(c chan struct{}) bool {
	select {
	case c <- struct{}{}:
		return true
	default:
		return false
	}
}
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.c.Instance != "" {
		w.Header().Set("X-Apex-Instance", h.c.Instance)
	}
	start := time.Now()
	defer func() { h.metrics.RequestLatency.Observe(time.Since(start)) }()
	fail := func(code int) {
		h.metrics.Rejected.Add(1)
		if code == 429 || code == 503 {
			w.Header().Set("Retry-After", "2")
		}
		http.Error(w, http.StatusText(code), code)
	}
	if r.URL.Path != "/v1/events" {
		fail(404)
		return
	}
	if r.Method != "POST" {
		fail(405)
		return
	}
	var a *agent
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		h.metrics.AuthFailures.Add(1)
		fail(401)
		return
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	for i := range h.agents {
		if subtle.ConstantTimeCompare([]byte(token), []byte(h.agents[i].Token)) == 1 && (h.agents[i].ExpiresAt.IsZero() || time.Now().Before(h.agents[i].ExpiresAt)) {
			a = &h.agents[i]
		}
	}
	if a == nil {
		h.metrics.AuthFailures.Add(1)
		fail(401)
		return
	}
	if !h.metrics.Ready.Load() {
		fail(503)
		return
	}
	if !take(a.slots) {
		fail(429)
		return
	}
	defer func() { <-a.slots }()
	if !take(h.slots) {
		fail(429)
		return
	}
	defer func() { <-h.slots }()
	h.metrics.ActiveRequests.Add(1)
	defer h.metrics.ActiveRequests.Add(-1)
	// Reserve the maximum expanded request budget before reading or allocating.
	h.metrics.RequestBytes.Add(1 << 20)
	defer h.metrics.RequestBytes.Add(-(1 << 20))
	if strings.Split(r.Header.Get("Content-Type"), ";")[0] != "application/x-ndjson" {
		fail(415)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	defer r.Body.Close()
	var reader io.Reader = r.Body
	switch r.Header.Get("Content-Encoding") {
	case "":
	case "gzip":
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			fail(400)
			return
		}
		defer gz.Close()
		reader = gz
	default:
		fail(415)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(reader, (1<<20)+1))
	if err != nil {
		var too *http.MaxBytesError
		if errors.As(err, &too) {
			fail(413)
		} else {
			fail(400)
		}
		return
	}
	if len(raw) > 1<<20 {
		fail(413)
		return
	}
	items := []Publication{}
	s := bufio.NewScanner(bytes.NewReader(raw))
	s.Buffer(make([]byte, 4096), event.MaxBytes+1)
	for s.Scan() {
		line := s.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if len(items) >= 256 {
			fail(413)
			return
		}
		if !json.Valid(line) {
			fail(400)
			return
		}
		var scope struct {
			Site string `json:"site_id"`
		}
		if json.Unmarshal(line, &scope) != nil {
			fail(400)
			return
		}
		if scope.Site != "" && scope.Site != a.Site {
			fail(403)
			return
		}
		e, eerr := event.Parse(line)
		var payload any
		topic := h.c.Topic
		var key string
		if eerr != nil {
			payload = event.DeadLetter{Version: 1, SourceSite: a.Site, Reason: eerr.Error(), Failed: time.Now().UTC(), RawHash: event.Hash(line)}
			topic = h.c.DLQ
			key = event.Hash(line)
		} else {
			if e.SiteID != a.Site {
				fail(403)
				return
			}
			if len(a.Datasets) > 0 && !slices.Contains(a.Datasets, e.Event.Dataset) {
				fail(403)
				return
			}
			if len(a.LogTypes) > 0 && !slices.Contains(a.LogTypes, e.Apex.LogType) {
				fail(403)
				return
			}
			env := event.Wrap(e, time.Now())
			payload = env
			key = env.ID
			if e.Apex.LogType == "audit" {
				topic = h.c.Critical
			}
		}
		b, _ := json.Marshal(payload)
		items = append(items, Publication{topic, []byte(key), b})
	}
	if s.Err() != nil {
		fail(413)
		return
	}
	if len(items) == 0 {
		fail(400)
		return
	}
	var publicationErr error
	if batch, ok := h.pub.(BatchPublisher); ok {
		publicationErr = batch.PublishBatch(ctx, items)
	} else {
		for _, item := range items {
			if err := h.pub.Publish(ctx, item.Topic, item.Key, item.Value); err != nil {
				publicationErr = err
				break
			}
		}
	}
	if publicationErr != nil {
		h.metrics.Failed.Add(1)
		fail(503)
		return
	}
	for _, item := range items {
		if item.Topic == h.c.DLQ {
			h.metrics.Quarantined.Add(1)
		}
	}
	h.metrics.Accepted.Add(int64(len(items)))
	h.metrics.LastAcceptedUnix.Store(time.Now().Unix())
	w.WriteHeader(http.StatusNoContent)
}
