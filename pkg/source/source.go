// Package source persists structured events before any agent delivery attempt.
package source

import (
	"apexanalytic/internal/event"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

type Input struct {
	ID, Kind, Level, Message, RequestID string
	Occurred, Created                   time.Time
	Attributes                          map[string]any
}
type Logger struct {
	mu                           sync.Mutex
	file                         *os.File
	writeErr                     error
	site, service, host, dataset string
}

// Open requires one writer per file. An incomplete tail must be recovered
// before reopening, so later writes cannot acknowledge a malformed line.
func Open(path, site, service, host, dataset string) (*Logger, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && info.Size() > 0 {
		var tail [1]byte
		_, err = f.ReadAt(tail[:], info.Size()-1)
		if err == nil && tail[0] != '\n' {
			err = errors.New("incomplete source file tail; recover before appending")
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Logger{file: f, site: site, service: service, host: host, dataset: dataset}, nil
}

var textSecrets = regexp.MustCompile(`(?i)(bearer\s+[^\s]+|(?:password|token|secret|authorization|cookie)\s*[:=]\s*[^\s,;]+)`)

func clean(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, v := range x {
			switch strings.ToLower(k) {
			case "password", "token", "authorization", "cookie", "secret":
				continue
			}
			out[k] = clean(v)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, v := range x {
			out[i] = clean(v)
		}
		return out
	case string:
		return textSecrets.ReplaceAllString(x, "[REDACTED]")
	default:
		return v
	}
}

func cleanAttributes(input map[string]any) (map[string]any, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var attrs map[string]any
	if err := decoder.Decode(&attrs); err != nil {
		return nil, err
	}
	return clean(attrs).(map[string]any), nil
}

func (l *Logger) Write(in Input) (string, error) {
	if in.ID == "" {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return "", err
		}
		in.ID = hex.EncodeToString(id[:])
	}
	now := time.Now().UTC()
	if in.Occurred.IsZero() {
		in.Occurred = now
	}
	if in.Created.IsZero() {
		in.Created = in.Occurred
	}
	e := event.Event{SchemaVersion: 1, Timestamp: in.Occurred.UTC(), SiteID: l.site, Message: clean(in.Message).(string), RequestID: in.RequestID}
	e.Event.ID = in.ID
	e.Event.Created = in.Created.UTC()
	e.Event.Dataset = l.dataset
	e.Service.Name = l.service
	e.Host.ID = l.host
	e.Apex.LogType = in.Kind
	e.Log.Level = in.Level
	if in.Attributes != nil {
		attrs, err := cleanAttributes(in.Attributes)
		if err != nil {
			return "", err
		}
		e.Attributes = attrs
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return "", err
	}
	if _, err = event.Parse(raw); err != nil {
		return "", err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return "", errors.New("source logger closed")
	}
	if l.writeErr != nil {
		return "", l.writeErr
	}
	if _, err = l.file.Write(append(raw, '\n')); err != nil {
		l.writeErr = errors.Join(errors.New("source append failed; recover before continuing"), err)
		return "", err
	}
	if err = l.file.Sync(); err != nil {
		return "", err
	}
	return in.ID, nil
}
func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
