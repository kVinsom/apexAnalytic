package deploy

import (
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type WorkerManifest struct {
	Image    string
	Previous map[string]string
	At       time.Time
	Schema   int
}

func Workers(ctx context.Context, o Options) (WorkerManifest, error) {
	manifest := WorkerManifest{Previous: map[string]string{}, Schema: 1, At: time.Now().UTC()}
	if o.Token == "" || o.Site == "" {
		return manifest, errors.New("worker rollout requires scoped canary credential")
	}
	dir := filepath.Join(".cache", "rollout")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return manifest, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "deploy.lock"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return manifest, err
	}
	_ = lock.Close()
	defer os.Remove(filepath.Join(dir, "deploy.lock"))
	image, err := docker(ctx, nil, "image", "inspect", "--format", "{{.Id}}", o.Image)
	if err != nil {
		return manifest, err
	}
	manifest.Image = image
	compose := func(ctx context.Context, image string, args ...string) (string, error) {
		return docker(ctx, []string{"WORKER_IMAGE=" + image}, append([]string{"compose", "-f", "compose.yaml", "-f", "deploy/compose.workers.yaml"}, args...)...)
	}
	replace := func(ctx context.Context, image, service string) error {
		if _, err := compose(ctx, image, "up", "-d", "--no-deps", service); err != nil {
			return err
		}
		id, err := compose(ctx, image, "ps", "-q", service)
		if err != nil {
			return err
		}
		if id == "" {
			return fmt.Errorf("worker %s is not running", service)
		}
		actual, err := docker(ctx, nil, "inspect", "--format", "{{.Image}}", id)
		if err == nil && actual != image {
			return fmt.Errorf("worker %s image mismatch", service)
		}
		return err
	}
	var updated []string
	restore := func(cleanup context.Context) error {
		var errs []error
		for i := len(updated) - 1; i >= 0; i-- {
			service := updated[i]
			if err := replace(cleanup, manifest.Previous[service], service); err != nil {
				errs = append(errs, fmt.Errorf("restore %s: %w", service, err))
			}
		}
		return errors.Join(errs...)
	}
	for _, service := range []string{"indexer", "indexer-audit"} {
		id, err := docker(ctx, nil, "compose", "ps", "-q", service)
		if err != nil || id == "" {
			return manifest, rollbackAfterFailure(ctx, fmt.Errorf("worker %s must already exist: %v", service, err), restore)
		}
		old, err := docker(ctx, nil, "inspect", "--format", "{{.Image}}", id)
		if err != nil {
			return manifest, rollbackAfterFailure(ctx, err, restore)
		}
		manifest.Previous[service] = strings.TrimSpace(old)
		updated = append(updated, service)
		if err = replace(ctx, image, service); err != nil {
			return manifest, rollbackAfterFailure(ctx, err, restore)
		}
		kind := "application"
		if service == "indexer-audit" {
			kind = "audit"
		}
		window, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = probe.CanaryKind(window, &http.Client{Timeout: 5 * time.Second}, "http://localhost:8080", o.ES, o.Token, os.Getenv("ES_API_KEY"), o.Site, kind)
		cancel()
		if err != nil {
			return manifest, rollbackAfterFailure(ctx, fmt.Errorf("worker canary failed: %w", err), restore)
		}
	}
	b, _ := json.MarshalIndent(manifest, "", "  ")
	if err = write(filepath.Join(dir, "workers.json"), append(b, '\n')); err != nil {
		return manifest, rollbackAfterFailure(ctx, err, restore)
	}
	return manifest, nil
}
