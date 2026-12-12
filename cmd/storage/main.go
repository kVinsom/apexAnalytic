package main

import (
	"apexanalytic/internal/storage"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	action := flag.String("action", "retention", "retention, snapshot, prune-snapshots, restore or aliases")
	aliases := flag.String("aliases", "deploy/elasticsearch/aliases.json", "reviewed additive mapping aliases")
	apply := flag.Bool("apply", false, "execute reviewed operation; default dry-run")
	es := flag.String("es", "http://localhost:9200", "Elasticsearch URL")
	repo := flag.String("repository", "apex-local", "configured snapshot repository")
	name := flag.String("name", "apex-"+time.Now().UTC().Format("20060102t150405"), "stable snapshot name")
	prefix := flag.String("prefix", "restored-apex", "isolated restore prefix")
	initRepo := flag.Bool("init-local-repository", false, "initialize local /snapshots repository")
	days := flag.Int("days", 30, "retention days, minimum 30")
	snapshotDays := flag.Int("snapshot-days", 90, "completed snapshot retention days, minimum 90")
	interval := flag.Duration("interval", 0, "periodic operation interval; zero means once")
	flag.Parse()
	if (*action == "snapshot" || *action == "prune-snapshots") && (*snapshotDays < 90 || *snapshotDays > 3650) {
		return fmt.Errorf("snapshot retention must be 90..3650 days")
	}
	if *interval != 0 && *interval < time.Minute {
		return fmt.Errorf("maintenance interval must be >=1m")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := storage.Client{URL: *es, Key: os.Getenv("ES_API_KEY"), HTTP: &http.Client{Timeout: 2 * time.Minute}}
	for {
		window, cancel := context.WithTimeout(ctx, 2*time.Minute)
		var err error
		switch *action {
		case "aliases":
			raw, e := os.ReadFile(*aliases)
			if e != nil {
				err = e
				break
			}
			var body any
			if e = json.Unmarshal(raw, &body); e != nil {
				err = e
				break
			}
			if *apply {
				_, err = client.Request(window, "PUT", "/apex-v1-*/_mapping", body)
			} else {
				fmt.Println(string(raw))
			}
		case "retention":
			selected, e := client.Retain(window, time.Now(), *days, *apply)
			err = e
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"selected": selected, "apply": *apply})
		case "snapshot":
			raw, e := client.Snapshot(window, *repo, *name, *initRepo, *apply)
			err = e
			if err == nil {
				fmt.Println(string(raw))
				if *apply {
					_, err = client.PruneSnapshots(window, *repo, time.Now(), *snapshotDays, true)
				}
			}
		case "prune-snapshots":
			selected, e := client.PruneSnapshots(window, *repo, time.Now(), *snapshotDays, *apply)
			err = e
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"selected": selected, "apply": *apply})
		case "restore":
			raw, e := client.Restore(window, *repo, *name, *prefix, *apply)
			err = e
			if err == nil {
				fmt.Println(string(raw))
			}
		default:
			err = fmt.Errorf("unknown storage action")
		}
		cancel()
		if err != nil {
			return err
		}
		if *interval == 0 {
			return nil
		}
		timer := time.NewTimer(*interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		*name = "apex-" + time.Now().UTC().Format("20060102t150405")
	}
}
