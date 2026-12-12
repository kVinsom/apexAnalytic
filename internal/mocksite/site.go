package mocksite

import (
	"apexanalytic/internal/event"
	"apexanalytic/pkg/source"
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Orders interface {
	Change(context.Context, event.Event, bool) error
	Verify(context.Context, SitePlan) error
}

const accessFile = "access.json"

// OpenSite retains raw source material and uses a single writer for normalized
// events. The Nginx sidecar owns access.json in the separate access directory.
func OpenSite(plan SitePlan, dir, accessDir, origin string, orders Orders) (http.Handler, io.Closer, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, "events.ndjson")
	logger, err := source.Open(path, plan.Site, "mock-shop", plan.Site, plan.Site)
	if err != nil {
		return nil, nil, err
	}
	app := siteApp{plan: plan, dir: dir, accessDir: accessDir, path: path, logger: logger, orders: orders}
	mux := http.NewServeMux()
	mux.Handle("POST /telemetry/frontend", logger.FrontendHandler(origin))
	mux.HandleFunc("GET /{$}", app.page)
	mux.HandleFunc("POST /api/orders", app.change)
	mux.HandleFunc("POST /api/login", app.login)
	mux.HandleFunc("POST /api/collect", app.collect)
	mux.HandleFunc("GET /api/evidence", app.evidence)
	return mux, logger, nil
}

type siteApp struct {
	plan                 SitePlan
	dir, accessDir, path string
	logger               *source.Logger
	orders               Orders
}

var page = template.Must(template.New("mock").Parse(`<!doctype html>
<html lang="en"><meta charset="utf-8"><title>{{.Site}} mock shop</title>
<h1>{{.Site}} mock shop</h1><button id="exercise">Exercise browser telemetry</button>
<script>
const reports = {{.Reports}};
function report(error, kind) {
  const report = reports.find(item => item.kind === kind);
  if (!report) return;
  fetch('/telemetry/frontend', {
    method: 'POST', keepalive: true,
    headers: {'Content-Type': 'application/json', 'X-Apex-Telemetry': '1'},
    body: JSON.stringify({...report, message: String(error.message || error).slice(0, 4096)})
  }).catch(() => {});
}
window.addEventListener('error', e => report(e.error || e.message, 'error'));
window.addEventListener('unhandledrejection', e => report(e.reason, 'unhandledrejection'));
document.querySelector('#exercise').addEventListener('click', () => {
  setTimeout(() => { throw new Error(reports[0].message); });
  Promise.reject(new Error(reports[1].message));
});
</script></html>`))

type browserReport struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Timestamp string `json:"timestamp"`
	Release   string `json:"release"`
	Message   string `json:"message"`
}

func (s SitePlan) reports() []browserReport {
	a, b := s.occurrence("browser-error").Envelope.Event, s.occurrence("browser-rejection").Envelope.Event
	return []browserReport{
		{a.Event.ID, "error", a.Timestamp.Format(timestampFormat), Release, "Synthetic exception token=synthetic-browser-value"},
		{b.Event.ID, "unhandledrejection", b.Timestamp.Format(timestampFormat), Release, "Synthetic rejection password=synthetic-browser-value"},
	}
}

const timestampFormat = "2006-01-02T15:04:05.999999999Z07:00"

func (a siteApp) page(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = page.Execute(w, struct {
		Site    string
		Reports []browserReport
	}{a.plan.Site, a.plan.reports()})
}

func input(e event.Event) source.Input {
	return source.Input{ID: e.Event.ID, Kind: e.Apex.LogType, Level: e.Log.Level, Message: e.Message,
		RequestID: e.RequestID, Occurred: e.Timestamp, Created: e.Event.Created, Attributes: e.Attributes}
}

func (a siteApp) change(w http.ResponseWriter, r *http.Request) {
	start := a.plan.occurrence("order-started").Envelope.Event
	done := a.plan.occurrence("order-completed").Envelope.Event
	audit := a.plan.occurrence("audit").Envelope.Event
	rollback := a.plan.occurrence("rollback-audit").Envelope.Event
	run := func() error {
		if _, err := a.logger.Write(input(start)); err != nil {
			return err
		}
		if err := a.orders.Change(r.Context(), audit, false); err != nil {
			return err
		}
		if err := a.orders.Change(r.Context(), rollback, true); err != nil {
			return err
		}
		if err := a.orders.Verify(r.Context(), a.plan); err != nil {
			return err
		}
		_, err := a.logger.Write(input(done))
		return err
	}
	if err := run(); err != nil {
		http.Error(w, "order scenario failed", http.StatusServiceUnavailable)
		return
	}
	access := a.plan.occurrence("access").Envelope.Event
	w.Header().Set("X-Mock-Event-ID", access.Event.ID)
	w.Header().Set("X-Mock-Request-ID", access.RequestID)
	w.Header().Set("X-Mock-Timestamp", access.Timestamp.Format(timestampFormat))
	w.WriteHeader(http.StatusNoContent)
}

func (a siteApp) login(w http.ResponseWriter, _ *http.Request) {
	in := input(a.plan.occurrence("denied-login").Envelope.Event)
	in.Attributes = map[string]any{"outcome": "denied", "password": "synthetic-login-value"}
	if _, err := a.logger.Write(in); err != nil {
		http.Error(w, "persistence unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusUnauthorized)
}

func (a siteApp) collect(w http.ResponseWriter, _ *http.Request) {
	if err := a.collectNative(); err != nil {
		http.Error(w, "native source collection unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a siteApp) collectNative() error {
	journal := a.plan.occurrence("journal").Envelope.Event
	raw, err := json.Marshal(map[string]string{
		"__CURSOR": journal.Event.ID, "__REALTIME_TIMESTAMP": strconv.FormatInt(journal.Timestamp.UnixMicro(), 10),
		"MESSAGE": "Synthetic journal record", "_SYSTEMD_UNIT": "mock-shop.service",
	})
	if err != nil {
		return err
	}
	// This is a retained synthetic journal export with one record per seed.
	journalPath := filepath.Join(a.dir, journal.Event.ID+".journal.json")
	if err := retainJournal(journalPath, raw); err != nil {
		return err
	}
	retained, err := os.ReadFile(journalPath)
	if err != nil {
		return err
	}
	in, err := source.Normalize("journald", retained, "", 0)
	if err != nil {
		return err
	}
	if _, err := a.logger.Write(in); err != nil {
		return err
	}
	// Startup is seeded but access duration comes from the observed request.
	access := a.plan.occurrence("access").Envelope.Event
	err = scanLines(filepath.Join(a.accessDir, accessFile), func(raw []byte) error {
		in, err := source.Normalize("access", raw, "", 0)
		if err != nil || in.ID != access.Event.ID {
			return nil
		}
		_, err = a.logger.Write(in)
		if err != nil {
			return err
		}
		return errFound
	})
	if errors.Is(err, errFound) {
		return nil
	}
	if err == nil {
		err = errors.New("seeded access record missing")
	}
	return err
}

func retainJournal(path string, raw []byte) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), "journal-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

var errFound = errors.New("source record located")

func scanLines(path string, visit func([]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() > 64<<20 {
		return fmt.Errorf("fixture file exceeds 64MiB: %s", filepath.Base(path))
	}
	scan := bufio.NewScanner(io.LimitReader(f, info.Size()))
	scan.Buffer(make([]byte, 4096), event.MaxBytes+1)
	for scan.Scan() {
		if err = visit(scan.Bytes()); err != nil {
			return err
		}
	}
	return scan.Err()
}

func (a siteApp) evidence(w http.ResponseWriter, r *http.Request) {
	if err := a.orders.Verify(r.Context(), a.plan); err != nil {
		http.Error(w, "business and outbox state unavailable", http.StatusServiceUnavailable)
		return
	}
	expected := make(map[string]Occurrence)
	for _, o := range a.plan.Occurrences {
		if o.Persistence == "file" {
			expected[o.Envelope.Event.Event.ID] = o
		}
	}
	found := make(map[string]event.Envelope)
	err := scanLines(a.path, func(raw []byte) error {
		e, err := event.Parse(raw)
		if err != nil {
			return err
		}
		o, ok := expected[e.Event.ID]
		if !ok {
			return nil
		}
		got := event.Wrap(e, o.Envelope.Received)
		want, err := resolveExpected(o, got)
		if err != nil || got.ID != want.ID || got.Fingerprint != want.Fingerprint {
			return fmt.Errorf("persisted mock %s differs from expectation", o.Name)
		}
		if previous, exists := found[o.Name]; exists && previous.Fingerprint != got.Fingerprint {
			return fmt.Errorf("multiple fingerprints in persisted mock %s", o.Name)
		}
		found[o.Name] = got
		return nil
	})
	if err != nil || len(expected) != len(found) {
		http.Error(w, "source evidence incomplete", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(found)
}

func resolveExpected(o Occurrence, observed event.Envelope) (event.Envelope, error) {
	if o.Name != "access" {
		return o.Envelope, nil
	}
	value, ok := observed.Event.Attributes["duration_ns"]
	if !ok {
		return event.Envelope{}, errors.New("missing observed access duration")
	}
	var n int64
	raw, err := json.Marshal(value)
	if err != nil || json.Unmarshal(raw, &n) != nil || n < 0 {
		return event.Envelope{}, errors.New("invalid observed access duration")
	}
	e := o.Envelope.Event
	e.Attributes = map[string]any{"http_method": "POST", "http_status": 204, "route": "/api/orders", "duration_ns": n}
	return event.Wrap(e, o.Envelope.Received), nil
}

// Origin is the exact externally visible browser origin, with no trailing slash.
func Origin(raw string) string { return strings.TrimRight(raw, "/") }
