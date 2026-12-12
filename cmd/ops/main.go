package main

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/ops"
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("operations monitor stopped", "error", err)
		os.Exit(1)
	}
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var success, failures, latency, dlqAge atomic.Int64
	var dlqSampleUnix atomic.Int64
	var dlqSampleOK atomic.Bool
	cfg, err := config.Load("ops")
	if err != nil {
		return err
	}
	clientKafka, err := kafka.New(cfg, false)
	if err != nil {
		return err
	}
	defer clientKafka.Close()
	file, err := os.OpenFile(env("ALERT_LOG", "/data/alerts.ndjson"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "apex_canary_last_success_timestamp_seconds %d\napex_canary_failures_total %d\napex_canary_duration_seconds %g\n", success.Load(), failures.Load(), float64(latency.Load())/1e9)
		fmt.Fprintf(w, "apex_dlq_oldest_retained_age_seconds %g\n", float64(dlqAge.Load())/1e9)
		healthy := 0
		if dlqSampleOK.Load() {
			healthy = 1
		}
		fmt.Fprintf(w, "apex_dlq_sample_last_success_timestamp_seconds %d\napex_dlq_sample_ok %d\n", dlqSampleUnix.Load(), healthy)
	})
	mux.HandleFunc("/alerts", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			http.Error(w, "method", 405)
			return
		}
		var payload struct {
			Status string `json:"status"`
			Alerts []struct {
				Status   string            `json:"status"`
				Labels   map[string]string `json:"labels"`
				StartsAt time.Time         `json:"startsAt"`
			} `json:"alerts"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536)).Decode(&payload); err != nil || len(payload.Alerts) > 128 {
			http.Error(w, "invalid alert batch", 400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, a := range payload.Alerts {
			entry := ops.AlertReceipt{Received: time.Now().UTC(), StartsAt: a.StartsAt, Status: a.Status,
				Alert: a.Labels["alertname"], Severity: a.Labels["severity"], Labels: a.Labels}
			if err := json.NewEncoder(file).Encode(entry); err != nil {
				http.Error(w, "alert storage unavailable", 503)
				return
			}
		}
		if err := file.Sync(); err != nil {
			http.Error(w, "alert storage unavailable", 503)
			return
		}
		w.WriteHeader(204)
	})
	srv := &http.Server{Addr: env("OPS_LISTEN", ":9095"), Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		start := time.Now()
		window, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := probe.Canary(window, client, env("RECEIVER_URL", "http://receiver:8080"), env("ES_URL", "http://elasticsearch:9200"), os.Getenv("APEX_AGENT_TOKEN"), os.Getenv("ES_API_KEY"), env("SITE_ID", "demo"))
		cancel()
		latency.Store(int64(time.Since(start)))
		sample, sampleCancel := context.WithTimeout(ctx, 3*time.Second)
		age, sampleErr := ops.OldestRetained(sample, clientKafka, cfg.DLQ)
		sampleCancel()
		if sampleErr == nil {
			dlqAge.Store(int64(age))
			dlqSampleUnix.Store(time.Now().Unix())
		}
		dlqSampleOK.Store(sampleErr == nil)
		if err != nil {
			failures.Add(1)
		} else {
			success.Store(time.Now().Unix())
		}
		select {
		case err := <-errs:
			return err
		case <-ctx.Done():
			drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return srv.Shutdown(drain)
		case <-ticker.C:
		}
	}
}
