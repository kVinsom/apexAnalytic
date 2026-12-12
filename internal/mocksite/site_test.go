package mocksite

import (
	"apexanalytic/internal/event"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type orderFixture struct {
	committed, rolledBack event.Event
}

func (f *orderFixture) Change(_ context.Context, e event.Event, rollback bool) error {
	if rollback {
		f.rolledBack = e
	} else {
		f.committed = e
	}
	return nil
}

func (f *orderFixture) Verify(_ context.Context, plan SitePlan) error {
	if f.committed.Event.ID != plan.occurrence("audit").Envelope.Event.Event.ID ||
		f.rolledBack.Event.ID != plan.occurrence("rollback-audit").Envelope.Event.Event.ID {
		return errors.New("site omitted an audit transaction")
	}
	return nil
}

func TestScenarioSourcesExerciseBothSites(t *testing.T) {
	start := time.Now().UTC()
	manifest, err := NewManifest(19, start, start)
	if err != nil {
		t.Fatal(err)
	}
	test := Scenario{Manifest: manifest, Client: &http.Client{Timeout: 5 * time.Second},
		Dir: filepath.Join(t.TempDir(), "evidence"), Sites: map[string]string{}}
	for _, site := range manifest.Sites {
		dir := t.TempDir()
		proxy := httptest.NewUnstartedServer(nil)
		origin := "http://" + proxy.Listener.Addr().String()
		backend, closer, err := OpenSite(site, dir, dir, origin, &orderFixture{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = closer.Close() })
		proxy.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/orders" {
				backend.ServeHTTP(w, r)
				return
			}
			rec := httptest.NewRecorder()
			backend.ServeHTTP(rec, r)
			if rec.Code == 204 {
				raw, _ := json.Marshal(map[string]any{
					"timestamp": rec.Header().Get("X-Mock-Timestamp"), "event_id": rec.Header().Get("X-Mock-Event-ID"),
					"request_id": rec.Header().Get("X-Mock-Request-ID"), "status": rec.Code,
					"method": r.Method, "path": r.URL.RequestURI(), "duration_seconds": "0.012",
				})
				if err := os.WriteFile(filepath.Join(dir, accessFile), append(raw, '\n'), 0600); err != nil {
					t.Error(err)
				}
			}
			w.WriteHeader(rec.Code)
		})
		proxy.Start()
		t.Cleanup(proxy.Close)
		test.Sites[site.Site] = proxy.URL
	}
	if err := test.Sources(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(test.Dir, "persistence.json"))
	if err != nil {
		t.Fatal(err)
	}
	var persisted map[string]map[string]event.Envelope
	if err := json.Unmarshal(raw, &persisted); err != nil {
		t.Fatal(err)
	}
	for _, plan := range manifest.Sites {
		if len(persisted[plan.Site]) != 7 {
			t.Fatalf("%s produced %d retained events, expected 7", plan.Site, len(persisted[plan.Site]))
		}
		if err := verifyEvidence(plan, persisted[plan.Site]); err != nil {
			t.Fatal(err)
		}
	}
}
