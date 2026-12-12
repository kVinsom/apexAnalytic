package main

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/oracle"
	"apexanalytic/internal/probe"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type report struct {
	Workload                                                 string
	LogType                                                  string
	LatencySamples                                           int
	LatencyPopulation                                        int64
	Run, OS, Arch, Go                                        string
	Started                                                  time.Time
	DurationSeconds, OfferedEPS, AcceptedEPS                 float64
	Offered, Attempted, Accepted, Rejected, GeneratorDropped int64
	ScheduledEvents, SchedulerMissedEvents                   int64
	DefinitelyRejected, Uncertain                            int64
	RawBytes, TransportBytes                                 int64
	P50Millis, P95Millis, P99Millis                          float64
	Reconciliation                                           oracle.Result
	Error                                                    string `json:",omitempty"`
}

// validateMeasurement checks evidence completeness, not workload-specific SLOs.
func (r report) validateMeasurement() error {
	if r.Accepted <= 0 {
		return fmt.Errorf("measurement accepted no events")
	}
	if r.Offered != r.Attempted+r.GeneratorDropped || r.Attempted != r.Accepted+r.Rejected || r.Rejected != r.DefinitelyRejected+r.Uncertain {
		return fmt.Errorf("measurement counters do not conserve generated outcomes")
	}
	if r.ScheduledEvents > 0 && (r.SchedulerMissedEvents < 0 || r.Offered+r.SchedulerMissedEvents != r.ScheduledEvents) {
		return fmt.Errorf("measurement counters do not conserve scheduled arrivals")
	}
	if int64(r.Reconciliation.Expected) != r.Accepted || int64(r.Reconciliation.Indexed) != r.Accepted || r.Reconciliation.Pending != 0 || r.Reconciliation.Corrupt != 0 {
		return fmt.Errorf("measurement lacks complete accepted-event reconciliation")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	return runWithOutput(os.Stdout)
}

func runWithOutput(stdout io.Writer) error {
	url := flag.String("url", "http://localhost:8080", "receiver base")
	es := flag.String("es", "http://localhost:9200", "ES base")
	site := flag.String("site", "demo", "authorized site")
	rate := flag.Int("rate", 100, "offered events/sec")
	duration := flag.Duration("duration", 30*time.Second, "arrival-rate duration")
	batchSize := flag.Int("batch", 32, "events/request <=128")
	workers := flag.Int("workers", 2, "bounded concurrent requests <=16")
	compression := flag.Bool("gzip", true, "compress HTTP transport")
	workload := flag.String("workload", "synthetic", "synthetic or realistic high-cardinality attributes/stack traces")
	logType := flag.String("log-type", "mixed", "mixed or one event category for isolated audit/fairness experiments")
	tokenFile := flag.String("token-file", "", "optional credential file reread per request for overlap-rotation experiments")
	ledger := flag.String("ledger", "", "accepted identity ledger (new file)")
	output := flag.String("report", "", "report JSON path")
	reconcileOnly := flag.Bool("reconcile-only", false, "reconcile existing ledger")
	ca := flag.String("ca", "", "additional trusted TLS CA")
	timeout := flag.Duration("recovery-timeout", 10*time.Minute, "reconciliation deadline (includes reading every ledger entry)")
	flag.Parse()
	kinds := []string{"access", "application", "frontend", "infrastructure", "security", "audit"}
	if *logType != "mixed" {
		valid := false
		for _, kind := range kinds {
			valid = valid || kind == *logType
		}
		if !valid {
			return fmt.Errorf("invalid log-type")
		}
		kinds = []string{*logType}
	}
	if *workload != "synthetic" && *workload != "realistic" {
		return fmt.Errorf("invalid workload")
	}
	if *rate < 1 || *rate > 20000 || *batchSize < 1 || *batchSize > 128 || *workers < 1 || *workers > 16 || *duration <= 0 || *duration > 6*time.Hour {
		return fmt.Errorf("invalid bounded workload")
	}
	transport := &http.Transport{MaxConnsPerHost: *workers, MaxIdleConnsPerHost: *workers, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	if *ca != "" {
		pool, _ := x509.SystemCertPool()
		if pool == nil {
			pool = x509.NewCertPool()
		}
		b, err := os.ReadFile(*ca)
		if err != nil {
			return err
		}
		if !pool.AppendCertsFromPEM(b) {
			return fmt.Errorf("invalid CA")
		}
		transport.TLSClientConfig.RootCAs = pool
	}
	client := &http.Client{Timeout: 35 * time.Second, Transport: transport}
	if *ledger == "" {
		return fmt.Errorf("-ledger is required")
	}
	ctx := context.Background()
	if *reconcileOnly {
		window, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		result, err := oracle.Reconcile(window, client, *es, os.Getenv("ES_API_KEY"), *ledger)
		_ = json.NewEncoder(stdout).Encode(result)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*ledger), 0700); err != nil {
		return err
	}
	file, err := os.OpenFile(*ledger, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	generated, err := os.OpenFile(*ledger+".generated.ndjson", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer generated.Close()
	outcomesFile, err := os.OpenFile(*ledger+".outcomes.ndjson", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer outcomesFile.Close()
	generatedWriter := bufio.NewWriterSize(generated, 64<<10)
	generatedEncoder := json.NewEncoder(generatedWriter)
	acceptedWriter := bufio.NewWriterSize(file, 64<<10)
	acceptedEncoder := json.NewEncoder(acceptedWriter)
	outcomeWriter := bufio.NewWriterSize(outcomesFile, 64<<10)
	outcomeEncoder := json.NewEncoder(outcomeWriter)
	var outcomeMu sync.Mutex
	var witnessErr error
	recordOutcome := func(records []oracle.Record, state string) {
		outcomeMu.Lock()
		defer outcomeMu.Unlock()
		for _, record := range records {
			row := struct {
				ID          string `json:"id"`
				Fingerprint string `json:"fingerprint"`
				State       string `json:"state"`
			}{record.ID, record.Fingerprint, state}
			if err := outcomeEncoder.Encode(row); err != nil {
				witnessErr = err
			}
		}
	}
	prototype := probe.Event(*site, "load")
	runID := prototype.Event.ID
	summary := report{Run: runID, OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version(), Started: time.Now().UTC()}
	summary.Workload = *workload
	summary.LogType = *logType
	type job struct {
		events  []event.Event
		records []oracle.Record
	}
	type outcome struct {
		status    int
		job       job
		accepted  bool
		latency   time.Duration
		raw, wire int64
	}
	jobs := make(chan job, *workers)
	results := make(chan outcome, *workers)
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var compressor *gzip.Writer
			if *compression {
				compressor = gzip.NewWriter(io.Discard)
			}
			for work := range jobs {
				var b bytes.Buffer
				encoder := json.NewEncoder(&b)
				for _, e := range work.events {
					_ = encoder.Encode(e)
				}
				raw := int64(b.Len())
				payload := b.Bytes()
				if compressor != nil {
					var zipped bytes.Buffer
					compressor.Reset(&zipped)
					_, _ = compressor.Write(payload)
					_ = compressor.Close()
					compressor.Reset(io.Discard)
					payload = zipped.Bytes()
				}
				start := time.Now()
				req, _ := http.NewRequest("POST", *url+"/v1/events", bytes.NewReader(payload))
				credential := os.Getenv("APEX_AGENT_TOKEN")
				if *tokenFile != "" {
					rawToken, readErr := os.ReadFile(*tokenFile)
					if readErr != nil {
						outcomeMu.Lock()
						witnessErr = errors.Join(witnessErr, fmt.Errorf("credential file: %w", readErr))
						outcomeMu.Unlock()
						results <- outcome{job: work, latency: time.Since(start), raw: raw, wire: int64(len(payload))}
						continue
					}
					credential = strings.TrimSpace(string(rawToken))
				}
				req.Header.Set("Authorization", "Bearer "+credential)
				req.Header.Set("Content-Type", "application/x-ndjson")
				if *compression {
					req.Header.Set("Content-Encoding", "gzip")
				}
				res, err := client.Do(req)
				ok := false
				status := 0
				if err == nil {
					status = res.StatusCode
					ok = res.StatusCode == 204
					_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
					_ = res.Body.Close()
				}
				results <- outcome{status: status, job: work, accepted: ok, latency: time.Since(start), raw: raw, wire: int64(len(payload))}
			}
		}()
	}
	var offered, dropped atomic.Int64
	dispatchDone := make(chan struct{})
	gap := time.Duration(float64(time.Second) * float64(*batchSize) / float64(*rate))
	arrivals, cancelArrivals := context.WithCancel(ctx)
	defer cancelArrivals()
	slots := schedule(arrivals, *duration, gap)
	go func() {
		defer close(dispatchDone)
		defer close(jobs)
		defer cancelArrivals()
		counter := 0
		ordinaryMessage := strings.Repeat("representative-stack-frame ", 40)
		largeMessage := strings.Repeat("stack-frame\n", 2700)
		mediumMessage := strings.Repeat("frame ", 650)
		realisticStack := strings.Repeat("\napp.executeQuery() /app/database.go:82", 700)
		for arrival := range slots {
			events := make([]event.Event, *batchSize)
			records := make([]oracle.Record, *batchSize)
			for i := range events {
				e := prototype
				e.Timestamp = arrival.UTC()
				e.Event.Created = e.Timestamp
				e.Event.ID = fmt.Sprintf("%s-%d", runID, counter)
				e.Message = ordinaryMessage
				if counter%100 == 0 {
					e.Message = largeMessage
				} else if counter%20 == 0 {
					e.Message = mediumMessage
				}
				e.Apex.LogType = kinds[counter%len(kinds)]
				if *workload == "realistic" {
					e.RequestID = fmt.Sprintf("request-%d", counter/10)
					e.Attributes = map[string]any{fmt.Sprintf("label_%d", counter): runID, "duration_ns": counter % 1000000}
					e.Message = fmt.Sprintf("request %s failed: upstream timeout\nmain.handleRequest()\n /app/server.go:142\nnet/http.(*conn).serve()\n /usr/local/go/src/net/http/server.go:2090", e.RequestID)
					if counter%100 == 0 {
						e.Message += realisticStack
					}
				}
				events[i] = e
				counter++
				w := event.Wrap(e, e.Timestamp)
				records[i] = oracle.Record{ID: w.ID, Index: w.Index, Fingerprint: w.Fingerprint}
			}
			offered.Add(int64(len(events)))
			for _, record := range records {
				if err := generatedEncoder.Encode(record); err != nil {
					outcomeMu.Lock()
					witnessErr = err
					outcomeMu.Unlock()
					return
				}
			}
			// Preserve the witness durability boundary before dispatching the batch.
			if err := errors.Join(generatedWriter.Flush(), generated.Sync()); err != nil {
				outcomeMu.Lock()
				witnessErr = err
				outcomeMu.Unlock()
				return
			}
			select {
			case jobs <- job{events: events, records: records}:
			default:
				dropped.Add(int64(len(events)))
				recordOutcome(records, "generator_overflow")
			}
		}
	}()
	go func() { <-dispatchDone; wg.Wait(); close(results) }()
	var latencies []float64
	var ledgerErr error
	for result := range results {
		n := int64(len(result.job.events))
		summary.Attempted += n
		summary.RawBytes += result.raw
		summary.TransportBytes += result.wire
		summary.LatencyPopulation++
		latency := float64(result.latency) / float64(time.Millisecond)
		if len(latencies) < 65536 {
			latencies = append(latencies, latency)
		} else if position := rand.Int64N(summary.LatencyPopulation); position < 65536 {
			latencies[position] = latency
		}
		if result.accepted {
			recordOutcome(result.job.records, "centrally_acknowledged")
			summary.Accepted += n
			for _, record := range result.job.records {
				if err := acceptedEncoder.Encode(record); err != nil {
					ledgerErr = err
				}
			}
		} else {
			if result.status == 0 || result.status >= 500 {
				summary.Uncertain += n
				recordOutcome(result.job.records, "uncertain")
			} else {
				summary.DefinitelyRejected += n
				recordOutcome(result.job.records, "rejected")
			}
			summary.Rejected += n
		}
	}
	ledgerErr = errors.Join(ledgerErr, acceptedWriter.Flush(), file.Sync(), outcomeWriter.Flush(), outcomesFile.Sync())
	outcomeMu.Lock()
	ledgerErr = errors.Join(ledgerErr, witnessErr)
	outcomeMu.Unlock()
	summary.DurationSeconds = time.Since(summary.Started).Seconds()
	summary.Offered = offered.Load()
	summary.GeneratorDropped = dropped.Load()
	summary.ScheduledEvents = int64(*duration/gap) * int64(*batchSize)
	summary.SchedulerMissedEvents = summary.ScheduledEvents - summary.Offered
	summary.OfferedEPS = float64(summary.Offered) / duration.Seconds()
	summary.AcceptedEPS = float64(summary.Accepted) / summary.DurationSeconds
	sort.Float64s(latencies)
	summary.LatencySamples = len(latencies)
	if len(latencies) > 0 {
		summary.P50Millis = latencies[len(latencies)/2]
		summary.P95Millis = latencies[min(len(latencies)-1, int(float64(len(latencies))*.95))]
		summary.P99Millis = latencies[min(len(latencies)-1, int(float64(len(latencies))*.99))]
	}
	window, cancel := context.WithTimeout(ctx, *timeout)
	summary.Reconciliation, err = oracle.Reconcile(window, client, *es, os.Getenv("ES_API_KEY"), *ledger)
	cancel()
	if int64(summary.Reconciliation.Expected) != summary.Accepted {
		ledgerErr = errors.Join(ledgerErr, fmt.Errorf("accepted ledger count differs from confirmed HTTP identities"))
	}
	err = errors.Join(err, ledgerErr, summary.validateMeasurement())
	if err != nil {
		summary.Error = err.Error()
	}
	b, _ := json.MarshalIndent(summary, "", "  ")
	fmt.Fprintln(stdout, string(b))
	if *output != "" {
		if e := os.WriteFile(*output, append(b, '\n'), 0600); e != nil {
			return e
		}
	}
	return err
}
