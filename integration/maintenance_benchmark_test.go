//go:build benchmarkintegration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/storage"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// BEN-21 deliberately measures a complete bounded collector process experiment,
// including checkpoint recovery/rescan, not steady-state Kafka capacity.
func BenchmarkBEN21VectorFixture(b *testing.B) {
	requireBench(b)
	if b.N != 1 {
		b.Fatal("Vector process experiment requires -benchtime=1x")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-tags", "integration", ".", "-run", "^TestVectorDiskBufferExhaustionAndRecovery$", "-count=1", "-v", "-timeout=4m")
	root, err := os.Getwd()
	if err != nil {
		b.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			b.Fatal("repository root not found")
		}
		root = parent
	}
	cmd.Dir = filepath.Join(root, "integration")
	cmd.Env = append(os.Environ(), "APEX_FAULT_TESTS=1")
	b.ResetTimer()
	out, err := cmd.CombinedOutput()
	b.StopTimer()
	b.Log(string(out))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(9000/b.Elapsed().Seconds(), "recovered-records/experiment-s")
}

func BenchmarkBEN22Maintenance(b *testing.B) {
	requireBench(b)
	if b.N != 1 {
		b.Fatal("snapshot experiment requires -benchtime=1x")
	}
	c := benchES(b)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	sc := storage.Client{URL: c.URL, HTTP: c.HTTP}
	dataset := benchID()
	envs := make([]event.Envelope, 32)
	for i := range envs {
		envs[i] = benchEvent(b, fmt.Sprint(i), dataset)
	}
	index := envs[0].Index
	deleteBenchIndex(b, c, index)
	if _, err := c.Bulk(ctx, envs); err != nil {
		b.Fatal(err)
	}
	if _, err := sc.Request(ctx, "POST", "/"+index+"/_refresh", nil); err != nil {
		b.Fatal(err)
	}
	repo, snapshot, prefix := "bench-"+benchID(), "apex-"+time.Now().UTC().Format("20060102t150405"), "restored-"+benchID()
	restored := prefix + "-" + index
	deleteBenchIndex(b, c, restored)
	if _, err := sc.Request(ctx, "PUT", "/_snapshot/"+repo, map[string]any{"type": "fs", "settings": map[string]string{"location": "/snapshots/" + repo}}); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := sc.Request(ctx, "DELETE", "/_snapshot/"+repo+"/"+snapshot, nil); err != nil {
			b.Error("snapshot cleanup", err)
		}
		if _, err := sc.Request(ctx, "DELETE", "/_snapshot/"+repo, nil); err != nil {
			b.Error("repository cleanup", err)
		}
	})
	b.ResetTimer()
	if _, err := sc.SnapshotIndex(ctx, repo, snapshot, index); err != nil {
		b.Fatal(err)
	}
	if _, err := sc.Restore(ctx, repo, snapshot, prefix, true); err != nil {
		b.Fatal(err)
	}
	if _, err := sc.Request(ctx, "POST", "/"+restored+"/_refresh", nil); err != nil {
		b.Fatal(err)
	}
	raw, err := sc.Request(ctx, "POST", "/"+restored+"/_search", map[string]any{"size": 100, "query": map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		b.Fatal(err)
	}
	var found struct {
		Hits struct {
			Hits []struct {
				Source event.Envelope `json:"_source"`
			}
		}
	}
	if err := json.Unmarshal(raw, &found); err != nil {
		b.Fatal(err)
	}
	if len(found.Hits.Hits) != len(envs) {
		b.Fatal("restored search count")
	}
	want := map[string]string{}
	for _, e := range envs {
		want[e.ID] = e.Fingerprint
	}
	for _, h := range found.Hits.Hits {
		if h.Source.Validate() != nil || want[h.Source.ID] != h.Source.Fingerprint || h.Source.Index != index {
			b.Fatal("restored content witness")
		}
		delete(want, h.Source.ID)
	}
	if len(want) != 0 {
		b.Fatal("restored duplicate/missing content")
	}
	b.StopTimer()
	b.ReportMetric(b.Elapsed().Seconds(), "snapshot-restore-search-seconds")
	if _, err := sc.Retain(ctx, time.Now(), 30, false); err != nil {
		b.Fatal("retention inventory dry-run", err)
	}
	if selected, err := sc.PruneSnapshots(ctx, repo, time.Now(), 90, false); err != nil || len(selected) != 0 {
		b.Fatal("snapshot pruning protection", selected, err)
	}
	verifyES(b, c, envs)
}
