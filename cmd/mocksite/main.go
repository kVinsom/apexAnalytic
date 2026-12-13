// Command mocksite runs the two-tenant synthetic order delivery exercise.
package main

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/deploy"
	"apexanalytic/internal/event"
	"apexanalytic/internal/mocksite"
	"apexanalytic/internal/outbox"
	"apexanalytic/internal/probe"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(ctx); err != nil {
		logger.Error("mock site command failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	mode := flag.String("mode", "manifest", "init, manifest, serve, relay, sources, verify, files or restore")
	seed := flag.Uint64("seed", 18, "fixture seed")
	start := flag.String("start", os.Getenv("MOCK_START"), "explicit RFC3339 fixture start")
	site := flag.String("site", os.Getenv("MOCK_SITE"), "site identity for serve/relay")
	data := flag.String("data", "/data/sources", "normalized and journal source directory")
	access := flag.String("access", "/access", "retained Nginx access directory")
	addr := flag.String("listen", ":8080", "mock website backend listen address")
	origin := flag.String("origin", os.Getenv("MOCK_ORIGIN"), "externally visible website origin")
	primary := flag.String("primary", "http://localhost:18081", "primary site's Nginx URL")
	protected := flag.String("protected", "http://localhost:18082", "protected site's Nginx URL")
	receiver := flag.String("receiver", env("MOCK_RECEIVER", "https://localhost:18443"), "central ingest origin")
	es := flag.String("es", "http://localhost:19200", "verification Elasticsearch URL")
	brokers := flag.String("brokers", "localhost:29092", "comma-separated verification brokers")
	kibana := flag.String("kibana", "", "optional Kibana URL and data-view check")
	dir := flag.String("evidence", "", "fresh evidence directory for sources, reused by verify")
	sourceEvidence := flag.String("source-evidence", "", "verified scenario directory for restore")
	destination := flag.String("destination", "", "empty restore destination Elasticsearch URL")
	snapshot := flag.String("snapshot", "", "snapshot name for restore")
	runtime := flag.String("runtime", ".cache/staging", "fresh staging runtime directory for init")
	ca := flag.String("ca", os.Getenv("MOCK_CA"), "trusted local PEM CA")
	browser := flag.Bool("browser", false, "use telemetry already submitted by real browser page")
	crash := flag.Bool("crash-after-send", false, "exit 75 after central acceptance before the relay marks the row")
	once := flag.Bool("once", false, "run one relay claim and exit")
	timeout := flag.Duration("timeout", 3*time.Minute, "deadline for scenario or one-shot relay")
	flag.Parse()
	if *mode == "init" {
		return initRuntime(*runtime, *seed, *start)
	}
	ts, err := time.Parse(time.RFC3339Nano, *start)
	if err != nil {
		return errors.New("supply an explicit RFC3339 start with -start or MOCK_START")
	}
	m, err := mocksite.NewManifest(*seed, ts, time.Now())
	if err != nil {
		return err
	}
	switch *mode {
	case "manifest":
		out := json.NewEncoder(os.Stdout)
		out.SetIndent("", "  ")
		return out.Encode(m)
	case "serve", "relay":
		for _, p := range m.Sites {
			if p.Site != *site {
				continue
			}
			open, cancel := context.WithTimeout(ctx, 15*time.Second)
			db, err := mocksite.OpenOrders(open, os.Getenv("MOCK_POSTGRES_URL"), p.Site)
			cancel()
			if err != nil {
				return err
			}
			defer db.DB.Close()
			if *mode == "serve" {
				if *origin == "" {
					return errors.New("supply a website origin")
				}
				handler, closer, err := mocksite.OpenSite(p, *data, *access, mocksite.Origin(*origin), db)
				if err != nil {
					return err
				}
				defer closer.Close()
				return serve(ctx, *addr, handler)
			}
			c, err := client(*ca)
			if err != nil {
				return err
			}
			if *once || *crash {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, *timeout)
				defer stop()
			}
			return relay(ctx, db, c, p, mocksite.Origin(*receiver), *once, *crash)
		}
		return errors.New("unknown mock site")
	case "sources", "verify", "files", "restore":
		if *dir == "" {
			return errors.New("supply an evidence directory")
		}
		c, err := client(*ca)
		if err != nil {
			return err
		}
		deadline, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		scenario := mocksite.Scenario{Client: c, Manifest: m, Sites: map[string]string{mocksite.Primary: *primary, mocksite.Protected: *protected},
			Receiver: mocksite.Origin(*receiver), ES: mocksite.Origin(*es), ESKey: os.Getenv("ES_API_KEY"),
			Kibana: mocksite.Origin(*kibana), Brokers: strings.Split(*brokers, ","), Dir: *dir}
		if *mode == "sources" {
			return scenario.Sources(deadline, *browser)
		}
		if *mode == "files" {
			return scenario.VerifyFiles(deadline, *site)
		}
		if *mode == "restore" {
			if *sourceEvidence == "" || *snapshot == "" {
				return errors.New("restore requires a snapshot name and source evidence directory")
			}
			return scenario.Restore(deadline, mocksite.Origin(*destination), *snapshot, *sourceEvidence)
		}
		return scenario.Verify(deadline)
	default:
		return errors.New("unknown mocksite mode")
	}
}

func initRuntime(dir string, seed uint64, start string) (result error) {
	if start == "" {
		start = time.Now().UTC().Format(time.RFC3339Nano)
	}
	ts, err := time.Parse(time.RFC3339Nano, start)
	if err != nil {
		return err
	}
	m, err := mocksite.NewManifest(seed, ts, time.Now())
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	certs := filepath.Join(dir, "tls")
	if err := os.Mkdir(certs, 0700); err != nil {
		return err
	}
	if err := deploy.EnsureLocalCertificate(certs, "staging-ingress"); err != nil {
		return err
	}
	if err := os.Chmod(filepath.Join(certs, "cert.pem"), 0644); err != nil {
		return fmt.Errorf("make staging trust root readable by collectors: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "staging.env"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, f.Close()) }()
	var agents []config.Agent
	if _, err := fmt.Fprintf(f, "MOCK_START=%s\nMOCK_SEED=%d\nAPEX_STAGE_RUNTIME=%s\nAPEX_STAGE_POSTGRES_PASSWORD=%s\n",
		m.Start.Format(time.RFC3339Nano), seed, filepath.ToSlash(dir), rand.Text()); err != nil {
		return err
	}
	for _, site := range m.Sites {
		for _, suffix := range []string{"", "_NEXT", "_EXPIRED"} {
			token := rand.Text()
			a := config.Agent{Token: token, Site: site.Site, Datasets: []string{site.Site}}
			if site.Site == mocksite.Primary && suffix == "" {
				a.Datasets = append(a.Datasets, "canary", "deploy")
			}
			if suffix == "_EXPIRED" {
				a.ExpiresAt = time.Now().Add(-time.Hour).UTC()
			}
			agents = append(agents, a)
			if _, err := fmt.Fprintf(f, "%s=%s\n", site.Credential+suffix, token); err != nil {
				return err
			}
		}
	}
	raw, err := json.Marshal(agents)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(f, "AGENTS_JSON=%s\nAPEX_AGENT_TOKEN=%s\n", raw, agents[0].Token); err != nil {
		return err
	}
	return f.Sync()
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func client(ca string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if ca != "" {
		raw, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return nil, errors.New("invalid trust root")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{
		Transport: transport, Timeout: 35 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func serve(ctx context.Context, addr string, handler http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			return errors.Join(err, srv.Close())
		}
		return nil
	}
}

func relay(ctx context.Context, db mocksite.PostgresOrders, c *http.Client, plan mocksite.SitePlan, receiver string, once, crash bool) error {
	token := os.Getenv(plan.Credential)
	if token == "" {
		return errors.New("mock relay credential required")
	}
	store := outbox.Store{DB: db.DB}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		n, err := store.Relay(ctx, plan.Site, 1, func(window context.Context, e event.Event) error {
			if e.SiteID != plan.Site {
				return errors.New("outbox violated mock site scope")
			}
			if err := probe.Send(window, c, receiver, token, []event.Event{e}); err != nil {
				return err
			}
			if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"site": e.SiteID, "event_id": e.Event.ID,
				"http": 204, "crash_after_send": crash}); err != nil {
				return err
			}
			if crash {
				os.Exit(75)
			}
			return nil
		})
		if ctx.Err() != nil {
			if once || crash {
				return ctx.Err()
			}
			return nil
		}
		if once || crash {
			if err != nil || n > 0 {
				return err
			}
		}
		if err != nil {
			slog.Warn("mock relay will retry", "site", plan.Site)
		}
		select {
		case <-ctx.Done():
			if once || crash {
				return ctx.Err()
			}
			return nil
		case <-ticker.C:
		}
	}
}
