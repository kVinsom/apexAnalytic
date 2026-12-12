package telemetry

import (
	"crypto/subtle"
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"runtime"
	"sync/atomic"
	"time"
)

type Metrics struct {
	Accepted, Rejected, Failed, Indexed, Quarantined, Duplicates atomic.Int64
	Ready                                                        atomic.Bool
	ActiveRequests, RequestBytes, ActiveWorkers, PendingRecords  atomic.Int64
	OldestPendingUnix, LastAcceptedUnix, AuthFailures, Conflicts atomic.Int64
	RequestLatency, BulkLatency                                  Histogram
	AdminToken                                                   string
	ProducerBytes, ProducerRecords                               func() int64
}

var buckets = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30}

type Histogram struct {
	counts [14]atomic.Int64
	sum    atomic.Int64
}

func (h *Histogram) Observe(d time.Duration) {
	seconds := d.Seconds()
	for i, b := range buckets {
		if seconds <= b {
			h.counts[i].Add(1)
		}
	}
	h.counts[13].Add(1)
	h.sum.Add(int64(d))
}
func (h *Histogram) write(w io.Writer, name string) {
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	for i, b := range buckets {
		fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, b, h.counts[i].Load())
	}
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_count %d\n%s_sum %g\n", name, h.counts[13].Load(), name, h.counts[13].Load(), name, float64(h.sum.Load())/1e9)
}

func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !m.Ready.Load() {
			http.Error(w, "not ready", 503)
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "apex_accepted_total %d\napex_rejected_total %d\napex_failed_total %d\napex_indexed_total %d\napex_quarantined_total %d\napex_duplicates_total %d\napex_ready %d\n", m.Accepted.Load(), m.Rejected.Load(), m.Failed.Load(), m.Indexed.Load(), m.Quarantined.Load(), m.Duplicates.Load(), boolInt(m.Ready.Load()))
		fmt.Fprintf(w, "apex_active_requests %d\napex_request_capacity 8\napex_inflight_request_bytes %d\napex_active_workers %d\napex_worker_capacity 4\napex_pending_records %d\napex_auth_failures_total %d\napex_identity_conflicts_total %d\napex_last_accepted_timestamp_seconds %d\n", m.ActiveRequests.Load(), m.RequestBytes.Load(), m.ActiveWorkers.Load(), m.PendingRecords.Load(), m.AuthFailures.Load(), m.Conflicts.Load(), m.LastAcceptedUnix.Load())
		age := float64(0)
		if oldest := m.OldestPendingUnix.Load(); oldest > 0 {
			age = max(0, float64(time.Now().Unix()-oldest))
		}
		fmt.Fprintf(w, "apex_oldest_pending_age_seconds %g\napex_retention_headroom_seconds %g\n", age, max(0, 604800-age))
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		fmt.Fprintf(w, "go_goroutines %d\ngo_memstats_heap_alloc_bytes %d\ngo_memstats_heap_sys_bytes %d\ngo_gc_cycles_total %d\ngo_gc_pause_seconds_total %g\n", runtime.NumGoroutine(), mem.HeapAlloc, mem.HeapSys, mem.NumGC, float64(mem.PauseTotalNs)/1e9)
		m.RequestLatency.write(w, "apex_request_duration_seconds")
		if m.ProducerBytes != nil {
			fmt.Fprintf(w, "apex_producer_buffered_bytes %d\napex_producer_byte_capacity 16777216\napex_producer_buffered_records %d\n", m.ProducerBytes(), m.ProducerRecords())
		}
		m.BulkLatency.write(w, "apex_bulk_duration_seconds")
	})
	// Profiles require a distinct administrative credential even on loopback.
	protect := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if m.AdminToken == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+m.AdminToken)) != 1 {
				http.Error(w, "unauthorized", 401)
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("/debug/pprof/", protect(pprof.Index))
	mux.HandleFunc("/debug/pprof/profile", protect(pprof.Profile))
	mux.HandleFunc("/debug/pprof/trace", protect(pprof.Trace))
	mux.HandleFunc("/debug/pprof/symbol", protect(pprof.Symbol))
	return mux
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
