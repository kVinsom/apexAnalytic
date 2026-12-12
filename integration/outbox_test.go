//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/outbox"
	"apexanalytic/internal/probe"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTransactionalOutboxCrashAndLeases(t *testing.T) {
	receiver, es, token := faultEnv(t)
	db, err := sql.Open("postgres", envDefault("POSTGRES_URL", "postgres://apex_fixture:fixture-only-local-password@localhost:15432/apex_fixture?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err = db.ExecContext(ctx, outbox.Schema); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS business_fixture(id text PRIMARY KEY,value int NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	e := probe.Event("demo", "outbox")
	e.Apex.LogType = "audit"
	e.Attributes = map[string]any{"actor": "fixture-actor", "action": "insert", "target": e.Event.ID, "result": "success", "transaction_id": e.Event.ID}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO business_fixture VALUES($1,1)`, e.Event.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = outbox.Enqueue(ctx, tx, e, e.Event.ID, 1); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	var count int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM audit_outbox WHERE id=$1`, e.Event.ID).Scan(&count); err != nil || count != 0 {
		t.Fatal("rollback leaked audit", err)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO business_fixture VALUES($1,1)`, e.Event.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = outbox.Enqueue(ctx, tx, e, e.Event.ID, 1); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	store := outbox.Store{DB: db}
	var delivered []event.Event
	_, err = store.Relay(ctx, "crashed-owner", 100, func(_ context.Context, e event.Event) error {
		send(t, receiver, token, []event.Event{e})
		delivered = append(delivered, e)
		return errors.New("crash after delivery before marking")
	})
	if err == nil {
		t.Fatal("crash not injected")
	}
	if _, err = db.ExecContext(ctx, `UPDATE audit_outbox SET lease_until=now()-interval '1 second' WHERE id=$1`, e.Event.ID); err != nil {
		t.Fatal(err)
	}
	n, err := store.Relay(ctx, "new-owner", 100, func(_ context.Context, e event.Event) error {
		send(t, receiver, token, []event.Event{e})
		delivered = append(delivered, e)
		return nil
	})
	if err != nil || n < 1 {
		t.Fatal(n, err)
	}
	if len(delivered) < 2 || delivered[len(delivered)-1].Event.ID != e.Event.ID || delivered[len(delivered)-2].Event.ID != e.Event.ID {
		t.Fatal("outbox retry changed identity")
	}
	e2 := probe.Event("demo", "outbox")
	reconcile(t, es, []event.Event{e})
	e2.Apex.LogType = "audit"
	e2.Attributes = map[string]any{"actor": "fixture-actor", "action": "insert", "target": e2.Event.ID, "result": "success", "transaction_id": e2.Event.ID}
	tx, _ = db.BeginTx(ctx, nil)
	if err = outbox.Enqueue(ctx, tx, e2, e2.Event.ID, 1); err != nil {
		t.Fatal(err)
	}
	e3 := e2
	e3.Event.ID += "-next"
	if err = outbox.Enqueue(ctx, tx, e3, e2.Event.ID, 2); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := store.Relay(ctx, fmt.Sprintf("parallel-%d", i), 1, func(_ context.Context, e event.Event) error { mu.Lock(); seen[e.Event.ID]++; mu.Unlock(); return nil })
			errs <- err
		}(i)
	}
	wg.Wait()
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if seen[e2.Event.ID] != 1 || seen[e3.Event.ID] > 1 {
		t.Fatal("duplicate claim or lost head", seen)
	}
	_, err = store.Relay(ctx, "tail", 100, func(_ context.Context, e event.Event) error { mu.Lock(); seen[e.Event.ID]++; mu.Unlock(); return nil })
	if err != nil || seen[e3.Event.ID] != 1 {
		t.Fatal("ordered tail abandoned", seen, err)
	}
}

func TestOutboxExpiredClaimStopsBeforeSendAndUsesPendingIndex(t *testing.T) {
	faultEnv(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dsn := envDefault("POSTGRES_URL", "postgres://apex_fixture:fixture-only-local-password@localhost:15432/apex_fixture?sslmode=disable")
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	schema := pq.QuoteIdentifier("reg_outbox_" + probe.Event("demo", "outbox").Event.ID)
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := db.ExecContext(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if _, err := db.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, outbox.Schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO audit_outbox(id,entity_id,sequence,payload,delivered_at)
SELECT 'old-'||g,'old-'||g,1,'{}'::jsonb,now() FROM generate_series(1,10000) g;
ANALYZE audit_outbox;`); err != nil {
		t.Fatal(err)
	}
	var plan string
	if err := db.QueryRowContext(ctx, `EXPLAIN (FORMAT JSON) SELECT id FROM audit_outbox
WHERE delivered_at IS NULL ORDER BY entity_id,sequence LIMIT 100 FOR UPDATE SKIP LOCKED`).Scan(&plan); err != nil ||
		!strings.Contains(plan, "audit_outbox_pending") {
		t.Fatal("pending claim scanned delivered history", plan, err)
	}
	for _, id := range []string{"first-entity", "second-entity"} {
		e := probe.Event("demo", "outbox")
		e.Event.ID = id
		e.Apex.LogType = "audit"
		e.Attributes = map[string]any{"actor": "test", "action": "insert", "target": id, "result": "success", "transaction_id": id}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := outbox.Enqueue(ctx, tx, e, id, 1); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	s := outbox.Store{DB: db}
	var firstID string
	calls := 0
	n, err := s.Relay(ctx, "same-worker", 2, func(window context.Context, e event.Event) error {
		calls++
		if calls != 1 {
			t.Fatal("expired claim reached delivery callback")
		}
		firstID = e.Event.ID
		if deadline, ok := window.Deadline(); !ok || time.Until(deadline) > 30*time.Second {
			t.Fatal("delivery outlived renewed lease window")
		}
		_, err := db.ExecContext(window, `UPDATE audit_outbox SET lease_until=now()-interval '1 second'
WHERE id<>$1 AND lease_owner IS NOT NULL`, firstID)
		return err
	})
	if err == nil || n != 1 || calls != 1 {
		t.Fatal(n, calls, err)
	}
	n, err = s.Relay(ctx, "same-worker", 2, func(_ context.Context, e event.Event) error {
		if e.Event.ID == firstID {
			t.Fatal("confirmed first row was redelivered")
		}
		return nil
	})
	if n != 1 || err != nil {
		t.Fatal(n, err)
	}
}
