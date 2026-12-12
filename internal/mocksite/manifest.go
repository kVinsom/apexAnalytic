// Package mocksite defines a bounded, seeded two-site delivery exercise.
package mocksite

import (
	"apexanalytic/internal/event"
	"encoding/json"
	"fmt"
	"time"
)

const (
	Primary   = "mock-primary"
	Protected = "mock-protected"
	Release   = "mock-v1"
)

type Manifest struct {
	Version int        `json:"version"`
	Seed    uint64     `json:"seed"`
	Start   time.Time  `json:"start"`
	Sites   []SitePlan `json:"sites"`
}

type SitePlan struct {
	Site        string       `json:"site"`
	Traffic     string       `json:"traffic"`
	Source      string       `json:"source_directory"`
	Credential  string       `json:"credential_env"`
	Occurrences []Occurrence `json:"occurrences"`
	Checks      []Check      `json:"checks"`
}

type Occurrence struct {
	Name        string         `json:"name"`
	Persistence string         `json:"expected_persistence"`
	Index       bool           `json:"expected_index"`
	Envelope    event.Envelope `json:"envelope"`
}

type Check struct {
	Name        string `json:"name"`
	Occurrence  string `json:"occurrence"`
	HTTP        int    `json:"expected_http"`
	Disposition string `json:"expected_disposition"`
}

func NewManifest(seed uint64, start, now time.Time) (Manifest, error) {
	start = start.UTC().Truncate(time.Microsecond)
	if start.IsZero() || !event.Wrap(event.Event{Timestamp: start}, now).Timely(now) {
		return Manifest{}, fmt.Errorf("start must be within the event replay window")
	}
	m := Manifest{Version: 1, Seed: seed, Start: start}
	for _, site := range []SitePlan{
		{Site: Primary, Traffic: "ordinary and noisy", Source: Primary, Credential: "APEX_MOCK_PRIMARY_TOKEN"},
		{Site: Protected, Traffic: "independent progress control", Source: Protected, Credential: "APEX_MOCK_PROTECTED_TOKEN"},
	} {
		base := fmt.Sprintf("apex-mock/v1/%d/%s/%s/", seed, start.Format(time.RFC3339Nano), site.Site)
		id := func(name string) string { return event.Hash([]byte(base + name)) }
		requestID := id("request")
		rollbackID := id("rollback-request")
		add := func(name, kind, level, message, req, persistence string, attrs map[string]any) {
			e := event.Event{SchemaVersion: 1, Timestamp: start, SiteID: site.Site, Message: message, RequestID: req, Attributes: attrs}
			e.Event.ID, e.Event.Created, e.Event.Dataset = id(name), start, site.Site
			e.Service.Name, e.Host.ID = "mock-shop", site.Site
			e.Apex.LogType, e.Log.Level = kind, level
			site.Occurrences = append(site.Occurrences, Occurrence{name, persistence, persistence != "rolled-back", event.Envelope{Event: e}})
		}
		add("access", "access", "info", "POST /api/orders 204", requestID, "file",
			map[string]any{"http_method": "POST", "http_status": 204, "route": "/api/orders", "duration_ns": 0})
		add("order-started", "application", "info", "Order change started", requestID, "file", nil)
		add("order-completed", "application", "info", "Order change committed", requestID, "file", nil)
		add("browser-error", "frontend", "error", "Synthetic exception [REDACTED]", "", "file",
			map[string]any{"release": Release, "error_kind": "error"})
		add("browser-rejection", "frontend", "error", "Synthetic rejection [REDACTED]", "", "file",
			map[string]any{"release": Release, "error_kind": "unhandledrejection"})
		add("journal", "infrastructure", "info", "Synthetic journal record", "", "file",
			map[string]any{"systemd_unit": "mock-shop.service"})
		add("denied-login", "security", "warn", "Synthetic login denied", id("login-request"), "file",
			map[string]any{"outcome": "denied"})
		add("audit", "audit", "info", "Order changed to shipped", requestID, "committed",
			map[string]any{"actor": "mock-user", "action": "change-status", "target": id("order"), "result": "success", "transaction_id": requestID})
		add("rollback-audit", "audit", "info", "Order changed to shipped", rollbackID, "rolled-back",
			map[string]any{"actor": "mock-user", "action": "change-status", "target": id("rollback-order"), "result": "success", "transaction_id": rollbackID})
		site.Checks = []Check{
			{"duplicate", "order-completed", 204, "existing fingerprint retained"},
			{"conflict", "order-completed", 204, "conflicting fingerprint quarantined"},
			{"invalid-schema", "order-started", 204, "raw hash quarantined"},
			{"malformed-json", "", 400, "rejected before publication"},
			{"cross-site", "order-started", 403, "rejected before publication"},
			{"cross-dataset", "order-started", 403, "rejected before publication"},
			{"invalid-credential", "order-started", 401, "rejected before publication"},
			{"rotation-overlap", "order-completed", 204, "replacement credential confirms duplicate"},
			{"rotation-expired", "order-completed", 401, "expired credential rejected"},
		}
		for i := range site.Occurrences {
			occurrence := &site.Occurrences[i]
			raw, err := json.Marshal(occurrence.Envelope.Event)
			if err != nil {
				return Manifest{}, err
			}
			canonical, err := event.Parse(raw)
			if err != nil {
				return Manifest{}, fmt.Errorf("%s/%s: %w", site.Site, occurrence.Name, err)
			}
			occurrence.Envelope = event.Wrap(canonical, start)
		}
		m.Sites = append(m.Sites, site)
	}
	return m, nil
}

func (s SitePlan) occurrence(name string) Occurrence {
	for _, o := range s.Occurrences {
		if o.Name == name {
			return o
		}
	}
	panic("unknown mock occurrence: " + name)
}
