// Package oracle reconciles identities and immutable content, never just counts.
package oracle

import (
	"apexanalytic/internal/event"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

type Record struct{ ID, Index, Fingerprint string }
type Result struct{ Expected, Indexed, Pending, Corrupt int }

func Reconcile(ctx context.Context, c *http.Client, es, key, path string) (Result, error) {
	var latest Result
	for {
		result, err := once(ctx, c, es, key, path)
		latest = result
		if err != nil {
			return latest, err
		}
		if result.Corrupt > 0 {
			return result, fmt.Errorf("%d payload/identity conflicts", result.Corrupt)
		}
		if result.Pending == 0 {
			return result, nil
		}
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return latest, ctx.Err()
		case <-timer.C:
		}
	}
}
func once(ctx context.Context, c *http.Client, es, key, path string) (Result, error) {
	result := Result{}
	f, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 4096), 4096)
	batch := []Record{}
	var flush func([]Record) error
	flush = func(batch []Record) error {
		if len(batch) == 0 {
			return nil
		}
		docs := []map[string]string{}
		for _, e := range batch {
			docs = append(docs, map[string]string{"_index": e.Index, "_id": e.ID})
		}
		b, _ := json.Marshal(map[string]any{"docs": docs})
		r, err := http.NewRequestWithContext(ctx, "POST", es+"/_mget", bytes.NewReader(b))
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
			return fmt.Errorf("oracle HTTP %d", res.StatusCode)
		}
		var out struct {
			Docs []struct {
				ID     string         `json:"_id"`
				Index  string         `json:"_index"`
				Found  bool           `json:"found"`
				Source event.Envelope `json:"_source"`
			} `json:"docs"`
		}
		limited := &io.LimitedReader{R: res.Body, N: (8 << 20) + 1}
		decoder := json.NewDecoder(limited)
		err = decoder.Decode(&out)
		if err == nil && decoder.Decode(new(any)) != io.EOF {
			err = fmt.Errorf("trailing oracle response data")
		}
		if limited.N == 0 {
			res.Body.Close()
			if len(batch) < 2 {
				return fmt.Errorf("oracle document exceeds response budget")
			}
			mid := len(batch) / 2
			if err := flush(batch[:mid]); err != nil {
				return err
			}
			return flush(batch[mid:])
		}
		if err != nil {
			return err
		}
		if len(out.Docs) != len(batch) {
			return fmt.Errorf("oracle cardinality mismatch")
		}
		for i, d := range out.Docs {
			want := batch[i]
			result.Expected++
			if !d.Found {
				result.Pending++
				continue
			}
			if d.ID != want.ID || d.Index != want.Index || d.Source.Fingerprint != want.Fingerprint || d.Source.Validate() != nil {
				result.Corrupt++
			} else {
				result.Indexed++
			}
		}
		return nil
	}
	for s.Scan() {
		var record Record
		if err := json.Unmarshal(s.Bytes(), &record); err != nil {
			return result, err
		}
		batch = append(batch, record)
		if len(batch) == 128 {
			if err := flush(batch); err != nil {
				return result, err
			}
			batch = batch[:0]
		}
	}
	if err = s.Err(); err != nil {
		return result, err
	}
	err = flush(batch)
	return result, err
}
