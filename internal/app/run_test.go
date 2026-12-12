package app

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"apexanalytic/internal/telemetry"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

type blockingPublisher struct{ entered, release chan struct{} }

func (p blockingPublisher) Publish(ctx context.Context, _ string, _, _ []byte) error {
	close(p.entered)
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func TestReceiverDrainsBeforeReturning(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := blockingPublisher{make(chan struct{}), make(chan struct{})}
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	token := "lifecycle-test-credential-32-bytes"
	c := config.Config{Agents: []config.Agent{{Site: "demo", Token: token}}}
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, c, listener, p, func(context.Context) error { return nil }, m, make(chan error))
	}()
	sent := make(chan error, 1)
	go func() {
		sent <- probe.Send(context.Background(), &http.Client{Timeout: 5 * time.Second}, "http://"+listener.Addr().String(), token, []event.Event{probe.Event("demo", "lifecycle")})
	}()
	<-p.entered
	cancel()
	deadline := time.Now().Add(time.Second)
	for m.Ready.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if m.Ready.Load() {
		t.Fatal("readiness stayed true during drain")
	}
	select {
	case <-done:
		t.Fatal("returned before publication completion")
	default:
	}
	close(p.release)
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if m.ActiveRequests.Load() != 0 || m.RequestBytes.Load() != 0 {
		t.Fatal("drain leaked budgets")
	}
}
func TestAdministrativeFailureStopsReceiver(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &telemetry.Metrics{}
	m.Ready.Store(true)
	adminErr := make(chan error, 1)
	adminErr <- errors.New("admin failed")
	err = serve(context.Background(), config.Config{}, listener, blockingPublisher{}, func(context.Context) error { return nil }, m, adminErr)
	if err == nil || m.Ready.Load() {
		t.Fatal("admin failure not joined and stopped")
	}
}
