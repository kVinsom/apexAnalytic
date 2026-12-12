package mocksite

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"apexanalytic/internal/storage"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Restore tests a snapshot in a separate, initially empty Elasticsearch
// instance with read-only access to the source repository volume.
func (s Scenario) Restore(ctx context.Context, destination, name, sourceEvidence string) (result error) {
	if destination == "" || destination == s.ES {
		return errors.New("restore requires a separate Elasticsearch destination")
	}
	if err := os.Mkdir(s.Dir, 0700); err != nil {
		return err
	}
	f, err := os.Open(filepath.Join(sourceEvidence, "persistence.json"))
	if err != nil {
		return err
	}
	defer f.Close()
	rows := make(map[string]map[string]event.Envelope)
	if err := json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&rows); err != nil {
		return err
	}
	for _, site := range s.Manifest.Sites {
		if err := verifyEvidence(site, rows[site.Site]); err != nil {
			return err
		}
	}
	const repository = "apex-local"
	const prefix = "restored-mocks"
	target := storage.Client{URL: destination, HTTP: s.Client}
	raw, err := target.Request(ctx, "GET", "/_cat/indices?format=json&h=index", nil)
	if err != nil {
		return err
	}
	var indices []json.RawMessage
	if err := json.Unmarshal(raw, &indices); err != nil || len(indices) != 0 {
		return errors.New("restore destination has existing indices")
	}
	source := storage.Client{URL: s.ES, Key: s.ESKey, HTTP: s.Client}
	backup, err := source.Snapshot(ctx, repository, name, true, true)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(s.Dir, "snapshot.json"), backup, 0600); err != nil {
		return err
	}
	settings := map[string]any{"type": "fs", "settings": map[string]any{"location": "/snapshots", "readonly": true}}
	if _, err := target.Request(ctx, "PUT", "/_snapshot/"+repository, settings); err != nil {
		return err
	}
	restored, err := target.Restore(ctx, repository, name, prefix, true)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(s.Dir, "restore.json"), restored, 0600); err != nil {
		return err
	}
	evidence, err := s.ledger("restored.ndjson")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, evidence.Close()) }()
	for _, site := range s.Manifest.Sites {
		for _, occurrence := range site.Occurrences {
			if !occurrence.Index {
				continue
			}
			env := occurrence.Envelope
			if occurrence.Persistence == "file" {
				env = rows[site.Site][occurrence.Name]
			}
			index := "restored-mocks-" + env.Index
			if err := probe.SearchableIn(ctx, s.Client, destination, "", index, env); err != nil {
				return fmt.Errorf("restore %s/%s: %w", site.Site, occurrence.Name, err)
			}
			if err := json.NewEncoder(evidence).Encode(map[string]string{"site": site.Site, "occurrence": occurrence.Name,
				"id": env.ID, "index": index, "fingerprint": env.Fingerprint}); err != nil {
				return err
			}
		}
	}
	return nil
}
