// Package replay accounts for every selected event in a durable operation ledger.
package replay

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/ingest"
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

type Entry struct {
	Version                                   int `json:"version"`
	Operation, ID, Fingerprint, Topic, Result string
	At                                        time.Time
}
type Options struct {
	Operation, Ledger, Topic, Critical string
	Interval                           time.Duration
}

func Load(path string, limit int, now time.Time) ([]event.DeadLetter, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("invalid replay limit")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 4096), event.MaxStoredBytes+4096)
	var entries []event.DeadLetter
	seen := map[string]bool{}
	for s.Scan() {
		if len(entries) >= limit {
			return nil, errors.New("manifest exceeds limit")
		}
		var d event.DeadLetter
		if err := json.Unmarshal(s.Bytes(), &d); err != nil {
			return nil, err
		}
		if d.Version != 1 || d.Original == nil || d.ReplayCount >= 1 || d.Original.ReplayCount >= 1 {
			return nil, errors.New("unreplayable entry; intervention required")
		}
		if err := d.Original.Validate(); err != nil {
			return nil, err
		}
		if !d.Original.Timely(now) || seen[d.Original.ID] {
			return nil, errors.New("expired or repeated replay identity")
		}
		seen[d.Original.ID] = true
		entries = append(entries, d)
	}
	return entries, s.Err()
}
func Apply(ctx context.Context, p ingest.Publisher, entries []event.DeadLetter, o Options) (int, error) {
	if o.Operation == "" || len(o.Operation) > 128 || o.Ledger == "" || o.Interval < 10*time.Millisecond {
		return 0, errors.New("operation, ledger and bounded interval required")
	}
	lock, err := os.OpenFile(o.Ledger+".lock", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, fmt.Errorf("replay ledger locked: %w", err)
	}
	_, _ = fmt.Fprintf(lock, "pid=%d\n", os.Getpid())
	_ = lock.Close()
	defer os.Remove(o.Ledger + ".lock")
	f, err := os.OpenFile(o.Ledger, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 4096), 4096)
	confirmed := map[string]string{}
	for s.Scan() {
		var e Entry
		if err := json.Unmarshal(s.Bytes(), &e); err != nil {
			return 0, errors.New("corrupt ledger; reconcile before resuming")
		}
		if e.Version != 1 {
			return 0, errors.New("unsupported ledger version")
		}
		if e.Result == "confirmed" {
			confirmed[e.ID] = e.Fingerprint
		}
	}
	if err := s.Err(); err != nil {
		return 0, err
	}
	appendEntry := func(e Entry) error {
		if err := json.NewEncoder(f).Encode(e); err != nil {
			return err
		}
		return f.Sync()
	}
	done := 0
	for _, d := range entries {
		e := *d.Original
		if fp, ok := confirmed[e.ID]; ok {
			if fp != e.Fingerprint {
				return done, errors.New("ledger identity-content conflict")
			}
			done++
			continue
		}
		e.ReplayCount++
		topic := o.Topic
		if e.Event.Apex.LogType == "audit" {
			topic = o.Critical
		}
		record := Entry{Version: 1, Operation: o.Operation, ID: e.ID, Fingerprint: e.Fingerprint, Topic: topic, Result: "attempt", At: time.Now().UTC()}
		if err := appendEntry(record); err != nil {
			return done, err
		}
		b, _ := json.Marshal(e)
		window, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = p.Publish(window, topic, []byte(e.ID), b)
		cancel()
		if err != nil {
			return done, err
		}
		record.Result = "confirmed"
		record.At = time.Now().UTC()
		if err := appendEntry(record); err != nil {
			return done, err
		}
		confirmed[e.ID] = e.Fingerprint
		done++
		timer := time.NewTimer(o.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return done, ctx.Err()
		case <-timer.C:
		}
	}
	return done, nil
}
