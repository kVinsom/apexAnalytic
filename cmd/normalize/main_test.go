package main

import (
	"apexanalytic/internal/event"
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// SRC-05 / R12: expected cursors use original wire bytes, including CRLF.
func TestDockerCLIPreservesRawByteOffsets(t *testing.T) {
	for _, separator := range []string{"\n", "\r\n"} {
		for _, final := range []bool{false, true} {
			t.Run(fmt.Sprintf("separator=%q/final=%t", separator, final), func(t *testing.T) {
				lines := []string{`{"log":"first","stream":"stdout","time":"2026-11-17T00:00:00Z"}`, `{"log":"世界","stream":"stderr","time":"2026-11-17T00:00:01Z"}`, `{"log":"last","stream":"stdout","time":"2026-11-17T00:00:02Z"}`}
				raw := strings.Join(lines, separator)
				if final {
					raw += separator
				}
				dir := t.TempDir()
				input := filepath.Join(dir, "docker.log")
				output := filepath.Join(dir, "events.ndjson")
				if err := os.WriteFile(input, []byte(raw), 0600); err != nil {
					t.Fatal(err)
				}
				f, err := os.Open(input)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				previous := os.Stdin
				os.Stdin = f
				defer func() { os.Stdin = previous }()
				const start int64 = 17
				if err := run("docker", "demo", "docker", "host", "docker", output, "original-file", start); err != nil {
					t.Fatal(err)
				}
				out, err := os.Open(output)
				if err != nil {
					t.Fatal(err)
				}
				defer out.Close()
				s := bufio.NewScanner(out)
				offset := start
				count := 0
				for s.Scan() {
					if count >= len(lines) {
						t.Fatal("extra event")
					}
					var e event.Event
					if err := json.Unmarshal(s.Bytes(), &e); err != nil {
						t.Fatal(err)
					}
					hash := sha256.Sum256([]byte(fmt.Sprintf("original-file\x00%d", offset)))
					if e.Event.ID != hex.EncodeToString(hash[:]) || e.Attributes["source_offset"] != float64(offset) {
						t.Fatalf("record %d: expected cursor %d, got %v", count, offset, e.Attributes)
					}
					offset += int64(len([]byte(lines[count])) + len(separator))
					count++
				}
				if err := s.Err(); err != nil {
					t.Fatal(err)
				}
				if count != len(lines) {
					t.Fatal(count)
				}
			})
		}
	}
}
