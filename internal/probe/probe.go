// Package probe checks acceptance and search visibility through independent APIs.
package probe

import (
	"apexanalytic/internal/event"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

func Event(site, dataset string) event.Event {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	now := time.Now().UTC()
	e := event.Event{SchemaVersion: 1, Timestamp: now, SiteID: site, Message: "Synthetic delivery probe"}
	e.Event.ID = hex.EncodeToString(id[:])
	e.Event.Dataset = dataset
	e.Event.Created = now
	e.Service.Name = "delivery-probe"
	e.Host.ID = "probe"
	e.Log.Level = "info"
	e.Apex.LogType = "application"
	return e
}
func Send(ctx context.Context, c *http.Client, receiver, token string, events []event.Event) error {
	return send(ctx, c, receiver, token, events, "")
}

func SendInstance(ctx context.Context, c *http.Client, receiver, token, instance string, e event.Event) error {
	return send(ctx, c, receiver, token, []event.Event{e}, instance)
}

func send(ctx context.Context, c *http.Client, receiver, token string, events []event.Event, instance string) error {
	var b bytes.Buffer
	for _, e := range events {
		if err := json.NewEncoder(&b).Encode(e); err != nil {
			return err
		}
	}
	r, err := http.NewRequestWithContext(ctx, "POST", receiver+"/v1/events", &b)
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/x-ndjson")
	r.Header.Set("Authorization", "Bearer "+token)
	res, err := c.Do(r)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	if res.StatusCode != 204 {
		return fmt.Errorf("acceptance HTTP %d", res.StatusCode)
	}
	if instance != "" && res.Header.Get("X-Apex-Instance") != instance {
		return fmt.Errorf("receiver instance mismatch; expected %q", instance)
	}
	return nil
}
func Searchable(ctx context.Context, c *http.Client, es, key string, e event.Envelope) error {
	return SearchableIn(ctx, c, es, key, e.Index, e)
}

// SearchableIn checks an envelope whose physical index may have been renamed
// during restoration. Its original immutable routing stays in the document.
func SearchableIn(ctx context.Context, c *http.Client, es, key, index string, e event.Envelope) error {
	body, _ := json.Marshal(map[string]any{"query": map[string]any{"ids": map[string]any{"values": []string{e.ID}}}})
	r, err := http.NewRequestWithContext(ctx, "POST", es+"/"+index+"/_search", bytes.NewReader(body))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	if key != "" {
		r.Header.Set("Authorization", "ApiKey "+key)
	}
	res, err := c.Do(r)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("search HTTP %d", res.StatusCode)
	}
	var out struct {
		Hits struct {
			Hits []struct {
				Source event.Envelope `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, event.MaxStoredBytes+4096)).Decode(&out); err != nil {
		return err
	}
	if len(out.Hits.Hits) != 1 {
		return fmt.Errorf("event not yet searchable with expected content")
	}
	stored := out.Hits.Hits[0].Source
	if stored.ID != e.ID || stored.Index != e.Index || stored.Fingerprint != e.Fingerprint || stored.Validate() != nil {
		return fmt.Errorf("event not yet searchable with expected content")
	}
	return nil
}
func Canary(ctx context.Context, c *http.Client, receiver, es, token, key, site string) error {
	return CanaryKind(ctx, c, receiver, es, token, key, site, "application")
}
func CanaryKind(ctx context.Context, c *http.Client, receiver, es, token, key, site, kind string) error {
	e := Event(site, "canary")
	e.Apex.LogType = kind
	if err := Send(ctx, c, receiver, token, []event.Event{e}); err != nil {
		return err
	}
	envelope := event.Wrap(e, time.Now())
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := Searchable(ctx, c, es, key, envelope); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
