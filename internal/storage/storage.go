package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

var indexName = regexp.MustCompile(`^apex-v1-[a-z0-9][a-z0-9_-]{0,63}-[0-9]{4}\.[0-9]{2}\.[0-9]{2}$`)
var safeName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,119}$`)

type Client struct {
	URL, Key string
	HTTP     *http.Client
}

func (c Client) Request(ctx context.Context, method, path string, body any) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(b)
	}
	r, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, reader)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	if c.Key != "" {
		r.Header.Set("Authorization", "ApiKey "+c.Key)
	}
	res, err := c.HTTP.Do(r)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, (8<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 8<<20 {
		return nil, fmt.Errorf("storage response too large")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("storage API HTTP %d", res.StatusCode)
	}
	return raw, nil
}
func Expired(name string, now time.Time, days int) bool {
	if days < 30 || !indexName.MatchString(name) {
		return false
	}
	date, err := time.Parse("2006.01.02", name[len(name)-10:])
	cutoff := now.UTC().AddDate(0, 0, -days)
	cutoff = time.Date(cutoff.Year(), cutoff.Month(), cutoff.Day(), 0, 0, 0, 0, time.UTC)
	return err == nil && date.Before(cutoff)
}
func (c Client) Retain(ctx context.Context, now time.Time, days int, apply bool) ([]string, error) {
	if days < 30 || days > 3650 {
		return nil, fmt.Errorf("retention must preserve the 30-day replay window")
	}
	raw, err := c.Request(ctx, "GET", "/_cat/indices/apex-v1-*?format=json&h=index", nil)
	if err != nil {
		return nil, err
	}
	var indices []struct {
		Index string `json:"index"`
	}
	if err = json.Unmarshal(raw, &indices); err != nil {
		return nil, err
	}
	if len(indices) > 10000 {
		return nil, fmt.Errorf("index inventory exceeds maintenance bound")
	}
	var selected []string
	for _, index := range indices {
		if Expired(index.Index, now, days) {
			selected = append(selected, index.Index)
		}
	}
	if apply {
		for _, name := range selected {
			if _, err = c.Request(ctx, "DELETE", "/"+name, nil); err != nil {
				return selected, err
			}
		}
	}
	return selected, nil
}
func (c Client) Snapshot(ctx context.Context, repo, name string, init, apply bool) ([]byte, error) {
	if !safeName.MatchString(repo) || !safeName.MatchString(name) {
		return nil, fmt.Errorf("invalid repository/snapshot name")
	}
	if !apply {
		return json.Marshal(map[string]any{"repository": repo, "snapshot": name, "indices": "apex-v1-*", "apply": false})
	}
	if init {
		if _, err := c.Request(ctx, "PUT", "/_snapshot/"+repo, map[string]any{"type": "fs", "settings": map[string]string{"location": "/snapshots"}}); err != nil {
			return nil, err
		}
	}
	return c.snapshot(ctx, repo, name, "apex-v1-*", true)
}

// SnapshotIndex creates a backup of one concrete application index.
func (c Client) SnapshotIndex(ctx context.Context, repo, name, index string) ([]byte, error) {
	if !safeName.MatchString(repo) || !safeName.MatchString(name) || !indexName.MatchString(index) {
		return nil, fmt.Errorf("snapshot requires safe names and a concrete application index")
	}
	return c.snapshot(ctx, repo, name, index, false)
}

func (c Client) snapshot(ctx context.Context, repo, name, indices string, ignoreUnavailable bool) ([]byte, error) {
	raw, err := c.Request(ctx, "PUT", "/_snapshot/"+repo+"/"+name+"?wait_for_completion=true", map[string]any{"indices": indices, "ignore_unavailable": ignoreUnavailable, "include_global_state": false})
	if err != nil {
		return nil, err
	}
	return raw, checkCompletion(raw, "snapshot", true)
}
func (c Client) Restore(ctx context.Context, repo, name, prefix string, apply bool) ([]byte, error) {
	if !safeName.MatchString(repo) || !safeName.MatchString(name) || !safeName.MatchString(prefix) || !strings.HasPrefix(prefix, "restored-") {
		return nil, fmt.Errorf("restore requires safe names and an isolated restored- prefix")
	}
	body := map[string]any{"indices": "apex-v1-*", "include_global_state": false, "rename_pattern": "(.+)", "rename_replacement": prefix + "-$1"}
	if !apply {
		return json.Marshal(body)
	}
	raw, err := c.Request(ctx, "POST", "/_snapshot/"+repo+"/"+name+"/_restore?wait_for_completion=true", body)
	if err != nil {
		return nil, err
	}
	return raw, checkCompletion(raw, "restore", false)
}

func checkCompletion(raw []byte, action string, requireState bool) error {
	var response struct {
		Snapshot struct {
			State  string `json:"state"`
			Shards struct {
				Total      *int `json:"total"`
				Successful *int `json:"successful"`
				Failed     *int `json:"failed"`
			} `json:"shards"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return fmt.Errorf("%s completion response: %w", action, err)
	}
	s := response.Snapshot.Shards
	state := response.Snapshot.State
	if s.Total == nil || s.Successful == nil || s.Failed == nil || *s.Total < 0 ||
		*s.Successful != *s.Total || *s.Failed != 0 || (requireState || state != "") && state != "SUCCESS" {
		return fmt.Errorf("%s did not confirm all shards (state %q)", action, state)
	}
	return nil
}

// PruneSnapshots only removes this application's completed, dated snapshots.
// Failed and in-progress snapshots require separate operator review.
func (c Client) PruneSnapshots(ctx context.Context, repo string, now time.Time, days int, apply bool) ([]string, error) {
	if !safeName.MatchString(repo) || days < 90 || days > 3650 {
		return nil, fmt.Errorf("safe repository and snapshot retention >=90 days required")
	}
	raw, err := c.Request(ctx, "GET", "/_snapshot/"+repo+"/_all", nil)
	if err != nil {
		return nil, err
	}
	var inventory struct {
		Snapshots []struct {
			Name  string `json:"snapshot"`
			State string `json:"state"`
			End   int64  `json:"end_time_in_millis"`
		} `json:"snapshots"`
	}
	if err = json.Unmarshal(raw, &inventory); err != nil {
		return nil, err
	}
	if len(inventory.Snapshots) > 10000 {
		return nil, fmt.Errorf("snapshot inventory exceeds maintenance bound")
	}
	cutoff := now.UTC().AddDate(0, 0, -days)
	var selected []string
	for _, s := range inventory.Snapshots {
		if !strings.HasPrefix(s.Name, "apex-") || !safeName.MatchString(s.Name) || s.State != "SUCCESS" || s.End <= 0 {
			continue
		}
		if _, err = time.Parse("20060102t150405", strings.TrimPrefix(s.Name, "apex-")); err != nil || !time.UnixMilli(s.End).Before(cutoff) {
			continue
		}
		selected = append(selected, s.Name)
	}
	if apply {
		for _, name := range selected {
			if _, err = c.Request(ctx, "DELETE", "/_snapshot/"+repo+"/"+name, nil); err != nil {
				return selected, err
			}
		}
	}
	return selected, nil
}
