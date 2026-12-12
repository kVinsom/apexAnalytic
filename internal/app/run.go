package app

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/elasticsearch"
	"apexanalytic/internal/indexer"
	"apexanalytic/internal/ingest"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/telemetry"
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func Run(role string) error {
	c, err := config.Load(role)
	if err != nil {
		return err
	}
	client, err := kafka.New(c, role == "indexer")
	if err != nil {
		return err
	}
	defer func() {
		client.AllowRebalance()
		leave, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := client.LeaveGroupContext(leave); err != nil {
			slog.Warn("group leave uncertain; retained offsets remain replayable", "error", err)
		}
		client.Close()
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ping, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = client.Ping(ping)
	cancel()
	if err != nil {
		return err
	}
	m := &telemetry.Metrics{AdminToken: os.Getenv("ADMIN_TOKEN")}
	m.ProducerBytes = client.BufferedProduceBytes
	m.ProducerRecords = client.BufferedProduceRecords
	admin := &http.Server{Addr: c.Admin, Handler: m.Handler(), ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second}
	adminListener, err := net.Listen("tcp", c.Admin)
	if err != nil {
		return err
	}
	adminErr := make(chan error, 1)
	adminDone := make(chan struct{})
	go func() { defer close(adminDone); adminErr <- admin.Serve(adminListener) }()
	defer func() { _ = admin.Close(); <-adminDone }()
	m.Ready.Store(true)
	if role == "receiver" {
		listener, err := net.Listen("tcp", c.Listen)
		if err != nil {
			return err
		}
		return serve(ctx, c, listener, kafka.Publisher{Client: client}, client.Ping, m, adminErr)
	}
	w := indexer.Worker{Sink: elasticsearch.New(c.ESURL, c.ESKey), Publisher: kafka.Publisher{Client: client}, DLQ: c.DLQ, Metrics: m}
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		select {
		case err := <-adminErr:
			return err
		default:
		}
		fetched := client.PollRecords(ctx, 128)
		if ctx.Err() != nil {
			client.AllowRebalance()
			break
		}
		if errs := fetched.Errors(); len(errs) > 0 {
			client.AllowRebalance()
			return errs[0].Err
		}
		records := fetched.Records()
		oldest := int64(0)
		for _, r := range records {
			if t := r.Timestamp.Unix(); t > 0 && (oldest == 0 || t < oldest) {
				oldest = t
			}
		}
		if oldest > 0 {
			m.OldestPendingUnix.Store(oldest)
		}
		// Stop fetching on SIGTERM while the current owned window has its own drain budget.
		window, end := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		done, workErr := w.ProcessPartitions(window, records)
		workErr = settleWindow(window, client, records, done, workErr)
		end()
		if workErr != nil {
			m.Failed.Add(1)
			m.Ready.Store(false)
		} else {
			m.OldestPendingUnix.Store(0)
			m.Ready.Store(ctx.Err() == nil)
			delay = 100 * time.Millisecond
		}
		client.AllowRebalance()
		if workErr != nil {
			slog.Warn("indexing window failed; retained for replay", "error", workErr)
			timer := time.NewTimer(delay + time.Duration(rand.Int64N(int64(delay/2)+1)))
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
			delay = min(delay*2, 5*time.Second)
		}
	}
	m.Ready.Store(false)
	return nil
}

type offsetClient interface {
	CommitRecords(context.Context, ...*kgo.Record) error
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
}

// settleWindow runs while the poll owner still blocks rebalance.
func settleWindow(ctx context.Context, client offsetClient, records, done []*kgo.Record, workErr error) error {
	var commitErr error
	if len(done) > 0 {
		commitErr = client.CommitRecords(ctx, done...)
	}
	if workErr == nil && commitErr == nil {
		return nil
	}
	completed := make(map[*kgo.Record]bool, len(done))
	if commitErr == nil {
		for _, r := range done {
			completed[r] = true
		}
	}
	offsets := map[string]map[int32]kgo.EpochOffset{}
	for _, r := range records {
		if completed[r] {
			continue
		}
		if offsets[r.Topic] == nil {
			offsets[r.Topic] = map[int32]kgo.EpochOffset{}
		}
		if _, exists := offsets[r.Topic][r.Partition]; !exists {
			offsets[r.Topic][r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
		}
	}
	if len(offsets) > 0 {
		client.SetOffsets(offsets)
	}
	return errors.Join(workErr, commitErr)
}
func serve(ctx context.Context, c config.Config, listener net.Listener, publisher ingest.Publisher, pingDependency func(context.Context) error, m *telemetry.Metrics, adminErr <-chan error) error {
	probeCtx, stopProbe := context.WithCancel(ctx)
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-probeCtx.Done():
				return
			case <-ticker.C:
				ping, cancel := context.WithTimeout(probeCtx, 2*time.Second)
				err := pingDependency(ping)
				cancel()
				if probeCtx.Err() == nil {
					m.Ready.Store(err == nil)
				}
			}
		}
	}()
	srv := &http.Server{Addr: c.Listen, Handler: ingest.New(c, publisher, m), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	errCh := make(chan error, 1)
	serverDone := make(chan struct{})
	go func() { defer close(serverDone); errCh <- srv.Serve(listener) }()
	defer func() { _ = srv.Close(); <-serverDone }()
	var err error
	select {
	case <-ctx.Done():
	case err = <-errCh:
	case err = <-adminErr:
	}
	stopProbe()
	<-probeDone
	m.Ready.Store(false)
	drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	shutdownErr := srv.Shutdown(drain)
	if shutdownErr != nil {
		_ = srv.Close()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return shutdownErr
}
