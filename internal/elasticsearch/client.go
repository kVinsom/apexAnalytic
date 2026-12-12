package elasticsearch

import (
	"apexanalytic/internal/event"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Result int

const (
	Success Result = iota
	Retry
	Permanent
	Conflict
	Duplicate
)

type Client struct {
	URL, Key string
	HTTP     *http.Client
}

var errResponseTooLarge = errors.New("ES response exceeds bound")

func New(address, key string) *Client {
	return &Client{strings.TrimRight(address, "/"), key, &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxConnsPerHost: 4, MaxIdleConnsPerHost: 4, ResponseHeaderTimeout: 4 * time.Second}}}
}
func (c *Client) request(ctx context.Context, method, path string, b []byte) ([]byte, int, error) {
	r, err := http.NewRequestWithContext(ctx, method, c.URL+path, bytes.NewReader(b))
	if err != nil {
		return nil, 0, err
	}
	contentType := "application/json"
	if path == "/_bulk" {
		contentType = "application/x-ndjson"
	}
	r.Header.Set("Content-Type", contentType)
	if c.Key != "" {
		r.Header.Set("Authorization", "ApiKey "+c.Key)
	}
	res, err := c.HTTP.Do(r)
	if err != nil {
		return nil, 0, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, (8<<20)+1))
	if len(raw) > 8<<20 {
		return nil, res.StatusCode, errResponseTooLarge
	}
	return raw, res.StatusCode, err
}
func (c *Client) Bulk(ctx context.Context, items []event.Envelope) ([]Result, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for _, e := range items {
		if err := e.Validate(); err != nil {
			return nil, err
		}
		_ = enc.Encode(map[string]any{"create": map[string]string{"_index": e.Index, "_id": e.ID}})
		_ = enc.Encode(e)
	}
	if b.Len() > 8<<20 {
		return nil, fmt.Errorf("bulk exceeds byte budget")
	}
	raw, status, err := c.request(ctx, "POST", "/_bulk", b.Bytes())
	if err != nil {
		return nil, err
	}
	if status == 413 && len(items) > 1 {
		mid := len(items) / 2
		a, err := c.Bulk(ctx, items[:mid])
		if err != nil {
			return nil, err
		}
		z, err := c.Bulk(ctx, items[mid:])
		return append(a, z...), err
	}
	if status == 413 && len(items) == 1 {
		return []Result{Permanent}, nil
	}
	if status != 200 {
		return nil, fmt.Errorf("bulk operational HTTP %d", status)
	}
	var response struct {
		Items []map[string]struct {
			Status int `json:"status"`
			Error  struct {
				Type string `json:"type"`
			} `json:"error"`
		} `json:"items"`
	}
	if err = json.Unmarshal(raw, &response); err != nil {
		return nil, err
	}
	if len(response.Items) != len(items) {
		return nil, fmt.Errorf("bulk item count mismatch")
	}
	results := make([]Result, len(items))
	var conflicts []int
	for i, item := range response.Items {
		v, ok := item["create"]
		if !ok || len(item) != 1 {
			return nil, fmt.Errorf("invalid bulk operation")
		}
		switch {
		case v.Status == 201:
			results[i] = Success
		case v.Status == 409:
			conflicts = append(conflicts, i)
		case v.Status == 400 && (v.Error.Type == "mapper_parsing_exception" || v.Error.Type == "document_parsing_exception" || v.Error.Type == "illegal_argument_exception"):
			results[i] = Permanent
		default:
			results[i] = Retry
		}
	}
	for start := 0; start < len(conflicts); start += 32 {
		if err := c.compare(ctx, items, conflicts[start:min(start+32, len(conflicts))], results); err != nil {
			return nil, err
		}
	}
	return results, nil
}

type documentKey struct {
	Index string `json:"_index"`
	ID    string `json:"_id"`
}

func (c *Client) compare(ctx context.Context, items []event.Envelope, positions []int, results []Result) error {
	docs := make([]documentKey, len(positions))
	for i, position := range positions {
		docs[i] = documentKey{Index: items[position].Index, ID: items[position].ID}
	}
	body, err := json.Marshal(struct {
		Docs []documentKey `json:"docs"`
	}{Docs: docs})
	if err != nil {
		return err
	}
	raw, status, err := c.request(ctx, "POST", "/_mget", body)
	if errors.Is(err, errResponseTooLarge) && len(positions) > 1 {
		mid := len(positions) / 2
		if err := c.compare(ctx, items, positions[:mid], results); err != nil {
			return err
		}
		return c.compare(ctx, items, positions[mid:], results)
	}
	if err != nil {
		return err
	}
	if status != 200 {
		return fmt.Errorf("duplicate lookup HTTP %d", status)
	}
	var response struct {
		Docs []struct {
			documentKey
			Found  bool            `json:"found"`
			Error  json.RawMessage `json:"error"`
			Source event.Envelope  `json:"_source"`
		} `json:"docs"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return err
	}
	if len(response.Docs) != len(docs) {
		return errors.New("duplicate lookup item count mismatch")
	}
	for i, doc := range response.Docs {
		if doc.documentKey != docs[i] {
			return errors.New("duplicate lookup identity mismatch")
		}
		position := positions[i]
		switch {
		case !doc.Found || len(doc.Error) != 0:
			results[position] = Retry
		case doc.Source.ID == doc.ID && doc.Source.Index == doc.Index &&
			doc.Source.Fingerprint == items[position].Fingerprint && doc.Source.Validate() == nil:
			results[position] = Duplicate
		default:
			results[position] = Conflict
		}
	}
	return nil
}
