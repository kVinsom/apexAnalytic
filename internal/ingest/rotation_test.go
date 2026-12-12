package ingest

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/telemetry"
	"testing"
	"time"
)

func TestCredentialRotationExpiryAndScope(t *testing.T) {
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	p := &pub{}
	h := New(config.Config{Agents: []config.Agent{{Token: token, Site: "demo", ExpiresAt: time.Now().Add(-time.Hour)}, {Token: token + "new", Site: "demo"}, {Token: token + "audit", Site: "demo", LogTypes: []string{"audit"}}}}, p, m)
	if request(h, valid(), token, "") != 401 {
		t.Fatal("expired credential accepted")
	}
	if request(h, valid(), token+"new", "") != 204 {
		t.Fatal("rotation credential rejected")
	}
	if request(h, valid(), token+"audit", "") != 403 {
		t.Fatal("scope bypass")
	}
	if h.agents[0].slots != h.agents[1].slots {
		t.Fatal("rotation bypasses source quota")
	}
}

func TestAgentDatasetScope(t *testing.T) {
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	h := New(config.Config{Agents: []config.Agent{
		{Token: token, Site: "demo", Datasets: []string{"other-site-index"}},
		{Token: token + "legacy", Site: "demo"},
	}}, &pub{}, m)
	if request(h, valid(), token, "") != 403 {
		t.Fatal("credential wrote outside its assigned dataset")
	}
	if request(h, valid(), token+"legacy", "") != 204 {
		t.Fatal("unscoped credential lost existing compatibility")
	}
}
