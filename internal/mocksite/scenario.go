package mocksite

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Scenario struct {
	Client   *http.Client
	Manifest Manifest
	Sites    map[string]string
	Receiver string
	ES       string
	ESKey    string
	Kibana   string
	Brokers  []string
	Dir      string
}

// Sources creates a fresh evidence directory, exercises the backend adapters
// and saves the exact source fingerprints before any direct ingress tests.
func (s Scenario) Sources(ctx context.Context, useBrowser bool) (result error) {
	if err := os.Mkdir(s.Dir, 0700); err != nil {
		return err
	}
	generated, err := s.ledger("generation.json")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, generated.Close()) }()
	if err := json.NewEncoder(generated).Encode(s.Manifest); err != nil {
		return err
	}
	outcomes, err := s.ledger("source-http.ndjson")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, outcomes.Close()) }()
	persisted, err := s.ledger("persistence.json")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, persisted.Close()) }()
	all := make(map[string]map[string]event.Envelope)
	for _, site := range s.Manifest.Sites {
		origin := Origin(s.Sites[site.Site])
		call := func(path string, status int, body []byte) error {
			headers := http.Header{}
			if body != nil {
				headers.Set("Content-Type", "application/json")
				headers.Set("Origin", origin)
				headers.Set("X-Apex-Telemetry", "1")
			}
			got, _, err := s.request(ctx, "POST", origin+path, body, headers)
			label, _, _ := strings.Cut(path, "?")
			return logHTTP(outcomes, site.Site, label, got, status, err)
		}
		if err := call("/api/orders?token=synthetic-query-value", 204, nil); err != nil {
			return err
		}
		if err := call("/api/login", 401, nil); err != nil {
			return err
		}
		if !useBrowser {
			for _, report := range site.reports() {
				body, err := json.Marshal(report)
				if err != nil {
					return err
				}
				if err := call("/telemetry/frontend", 204, body); err != nil {
					return err
				}
			}
		}
		if err := call("/api/collect", 204, nil); err != nil {
			return err
		}
		got, body, err := s.request(ctx, "GET", origin+"/api/evidence", nil, nil)
		if err = logHTTP(outcomes, site.Site, "persistence", got, 200, err); err != nil {
			return err
		}
		rows := make(map[string]event.Envelope)
		if err := json.Unmarshal(body, &rows); err != nil {
			return err
		}
		if err := verifyEvidence(site, rows); err != nil {
			return err
		}
		all[site.Site] = rows
	}
	return json.NewEncoder(persisted).Encode(all)
}

func verifyEvidence(site SitePlan, rows map[string]event.Envelope) error {
	count := 0
	for _, o := range site.Occurrences {
		if o.Persistence != "file" {
			continue
		}
		count++
		row := rows[o.Name]
		want, err := resolveExpected(o, row)
		if err != nil || row.Validate() != nil || row.Index != want.Index || row.ID != want.ID || row.Fingerprint != want.Fingerprint {
			return fmt.Errorf("source mismatch for %s/%s", site.Site, o.Name)
		}
	}
	if len(rows) != count {
		return fmt.Errorf("unexpected number of persisted source occurrences for %s", site.Site)
	}
	return nil
}

func (s Scenario) VerifyFiles(ctx context.Context, siteID string) error {
	f, err := os.Open(filepath.Join(s.Dir, "persistence.json"))
	if err != nil {
		return err
	}
	defer f.Close()
	rows := make(map[string]map[string]event.Envelope)
	if err := json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&rows); err != nil {
		return err
	}
	for _, site := range s.Manifest.Sites {
		if site.Site != siteID {
			continue
		}
		if err := verifyEvidence(site, rows[siteID]); err != nil {
			return err
		}
		for _, o := range site.Occurrences {
			if o.Persistence == "file" {
				if err := s.waitSearch(ctx, rows[siteID][o.Name]); err != nil {
					return fmt.Errorf("%s/%s: %w", siteID, o.Name, err)
				}
			}
		}
		return nil
	}
	return fmt.Errorf("unknown fixture site %q", siteID)
}

type deadLetterKey struct {
	site, reason, identity, fingerprint string
}

// Verify waits for Vector and the audit relay before sending negative controls.
// It validates both the index and the broker's quarantine dispositions.
func (s Scenario) Verify(ctx context.Context) (result error) {
	f, err := os.Open(filepath.Join(s.Dir, "persistence.json"))
	if err != nil {
		return err
	}
	defer f.Close()
	rows := make(map[string]map[string]event.Envelope)
	if err := json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&rows); err != nil {
		return err
	}
	indexed, err := s.ledger("indexing.ndjson")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, indexed.Close()) }()
	outcomes, err := s.ledger("central-http.ndjson")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, outcomes.Close()) }()
	quarantine, err := s.ledger("quarantine.ndjson")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, quarantine.Close()) }()
	if strings.HasPrefix(s.Receiver, "https://") {
		if err := s.rejectUntrusted(ctx); err != nil {
			return err
		}
		if err := json.NewEncoder(outcomes).Encode(map[string]string{"check": "wrong-trust-root", "result": "rejected before HTTP"}); err != nil {
			return err
		}
	}
	for _, site := range s.Manifest.Sites {
		if err := verifyEvidence(site, rows[site.Site]); err != nil {
			return err
		}
		for _, o := range site.Occurrences {
			e := o.Envelope
			if o.Persistence == "file" {
				e = rows[site.Site][o.Name]
			}
			if o.Index {
				if err := s.waitSearch(ctx, e); err != nil {
					return fmt.Errorf("%s/%s: %w", site.Site, o.Name, err)
				}
			} else if err := s.absent(ctx, e); err != nil {
				return err
			}
			if err := json.NewEncoder(indexed).Encode(map[string]any{"site": site.Site, "occurrence": o.Name,
				"id": e.ID, "fingerprint": e.Fingerprint, "searchable": o.Index}); err != nil {
				return err
			}
		}
	}
	started := time.Now()
	expected := make(map[deadLetterKey]bool)
	for i, site := range s.Manifest.Sites {
		for _, check := range site.Checks {
			token := os.Getenv(site.Credential)
			e := event.Event{}
			if check.Occurrence != "" {
				e = site.occurrence(check.Occurrence).Envelope.Event
			}
			switch check.Name {
			case "conflict":
				e.Message = "Synthetic conflicting order event"
				wrapped := event.Wrap(e, started)
				expected[deadLetterKey{site.Site, "identity_content_conflict", wrapped.ID, wrapped.Fingerprint}] = true
			case "invalid-schema":
				e.SchemaVersion = 999
			case "cross-site":
				e.SiteID = s.Manifest.Sites[1-i].Site
			case "cross-dataset":
				e.Event.Dataset = s.Manifest.Sites[1-i].Site
			case "invalid-credential":
				token = "synthetic-unconfigured-credential"
			case "rotation-overlap":
				token = os.Getenv(site.Credential + "_NEXT")
			case "rotation-expired":
				token = os.Getenv(site.Credential + "_EXPIRED")
			}
			if token == "" {
				return fmt.Errorf("missing runtime credential for %s/%s", site.Site, check.Name)
			}
			raw, err := json.Marshal(e)
			if err != nil {
				return err
			}
			switch check.Name {
			case "malformed-json":
				raw = []byte("{")
			case "invalid-schema":
				expected[deadLetterKey{site.Site, "unsupported_schema", event.Hash(raw), ""}] = true
			}
			got, _, err := s.request(ctx, "POST", s.Receiver+"/v1/events", raw, http.Header{
				"Authorization": {"Bearer " + token}, "Content-Type": {"application/x-ndjson"},
			})
			if err := logHTTP(outcomes, site.Site, check.Name, got, check.HTTP, err); err != nil {
				return err
			}
		}
	}
	if err := s.observeQuarantine(ctx, started, expected, quarantine); err != nil {
		return err
	}
	for _, site := range s.Manifest.Sites {
		if err := probe.Searchable(ctx, s.Client, s.ES, s.ESKey, site.occurrence("order-completed").Envelope); err != nil {
			return fmt.Errorf("canonical content after conflict: %w", err)
		}
	}
	if s.Kibana != "" {
		code, raw, err := s.request(ctx, "GET", s.Kibana+"/api/data_views/data_view/apex-v1", nil, nil)
		var view struct {
			DataView struct{ ID, Title string } `json:"data_view"`
		}
		if err != nil || code != 200 || json.Unmarshal(raw, &view) != nil || view.DataView.ID != "apex-v1" || view.DataView.Title != "apex-v1-*" {
			return fmt.Errorf("Kibana data view verification failed (HTTP %d)", code)
		}
	}
	return nil
}

func (s Scenario) rejectUntrusted(ctx context.Context) error {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	transport.TLSClientConfig = &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}
	check := s
	check.Client = &http.Client{Transport: transport, Timeout: 5 * time.Second}
	_, _, err := check.request(ctx, "GET", s.Receiver+"/v1/events", nil, nil)
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		return fmt.Errorf("expected TLS rejection for untrusted ingress certificate, got %v", err)
	}
	return nil
}

func (s Scenario) waitSearch(ctx context.Context, e event.Envelope) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := probe.Searchable(ctx, s.Client, s.ES, s.ESKey, e)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func (s Scenario) absent(ctx context.Context, e event.Envelope) error {
	h := http.Header{}
	if s.ESKey != "" {
		h.Set("Authorization", "ApiKey "+s.ESKey)
	}
	code, _, err := s.request(ctx, "GET", s.ES+"/"+url.PathEscape(e.Index)+"/_doc/"+url.PathEscape(e.ID), nil, h)
	if err != nil {
		return err
	}
	if code != 404 {
		return fmt.Errorf("rolled-back audit absence returned HTTP %d", code)
	}
	return nil
}

func (s Scenario) observeQuarantine(ctx context.Context, started time.Time, pending map[deadLetterKey]bool, w io.Writer) error {
	c, err := kgo.NewClient(kgo.SeedBrokers(s.Brokers...), kgo.ConsumeTopics("apex.dlq.v1"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(started.Add(-time.Second).UnixMilli())))
	if err != nil {
		return err
	}
	defer c.Close()
	for len(pending) > 0 {
		fetch := c.PollRecords(ctx, 128)
		if err := fetch.Err(); err != nil {
			return fmt.Errorf("observe DLQ (%d outstanding): %w", len(pending), err)
		}
		for _, rec := range fetch.Records() {
			var d event.DeadLetter
			if json.Unmarshal(rec.Value, &d) != nil || d.Failed.Before(started) {
				continue
			}
			key := deadLetterKey{site: d.SourceSite, reason: d.Reason, identity: d.RawHash}
			if d.Original != nil && d.Original.Validate() == nil {
				key.identity, key.fingerprint = d.Original.ID, d.Original.Fingerprint
			}
			if pending[key] {
				if err := json.NewEncoder(w).Encode(map[string]any{"site": key.site, "reason": key.reason,
					"identity": key.identity, "fingerprint": key.fingerprint, "partition": rec.Partition, "offset": rec.Offset}); err != nil {
					return err
				}
				delete(pending, key)
			}
		}
	}
	return nil
}

func (s Scenario) ledger(name string) (*os.File, error) {
	return os.OpenFile(filepath.Join(s.Dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
}

func logHTTP(w io.Writer, site, check string, got, want int, requestErr error) error {
	if err := json.NewEncoder(w).Encode(map[string]any{"site": site, "check": check, "http": got, "expected": want}); err != nil {
		return err
	}
	if requestErr != nil {
		return requestErr
	}
	if got != want {
		return fmt.Errorf("%s/%s: HTTP %d, expected %d", site, check, got, want)
	}
	return nil
}

func (s Scenario) request(ctx context.Context, method, endpoint string, body []byte, headers http.Header) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header = headers
	res, err := s.Client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return res.StatusCode, raw, err
}
