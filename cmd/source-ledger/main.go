// source-ledger creates an identity/content oracle from a bounded retained source set.
package main

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/oracle"
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func main() {
	pattern := flag.String("input", "", "reviewed retained NDJSON glob")
	output := flag.String("output", "", "new identity ledger")
	limit := flag.Int("limit", 100000, "maximum unique source records <=1000000")
	flag.Parse()
	if err := run(*pattern, *output, *limit); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(pattern, output string, limit int) error {
	if limit < 1 || limit > 1000000 {
		return fmt.Errorf("invalid source selection bound")
	}
	paths, err := filepath.Glob(pattern)
	if err != nil || len(paths) == 0 || len(paths) > 1000 {
		return fmt.Errorf("select 1..1000 retained source files")
	}
	out, err := os.OpenFile(output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	seen := map[string]string{}
	for _, path := range paths {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 4096), 65537)
		for scanner.Scan() {
			e, err := event.Parse(scanner.Bytes())
			if err != nil {
				_ = file.Close()
				return fmt.Errorf("source event is not replayable as valid v1; inspect hash-only quarantine: %w", err)
			}
			w := event.Wrap(e, time.Now())
			if fp, exists := seen[w.ID]; exists {
				if fp != w.Fingerprint {
					_ = file.Close()
					return fmt.Errorf("source identity-content conflict")
				}
				continue
			}
			if len(seen) >= limit {
				_ = file.Close()
				return fmt.Errorf("source selection exceeds limit")
			}
			seen[w.ID] = w.Fingerprint
			if err := json.NewEncoder(out).Encode(oracle.Record{ID: w.ID, Index: w.Index, Fingerprint: w.Fingerprint}); err != nil {
				_ = file.Close()
				return err
			}
		}
		err = scanner.Err()
		_ = file.Close()
		if err != nil {
			return err
		}
	}
	if err = out.Sync(); err != nil {
		return err
	}
	fmt.Printf("recorded %d source-persisted identities; this does not claim central acknowledgement\n", len(seen))
	return nil
}
