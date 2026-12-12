// Package outbox closes the business-transaction-to-audit-event crash window.
package outbox

import (
	"apexanalytic/internal/event"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const Schema = `CREATE TABLE IF NOT EXISTS audit_outbox (
 id text PRIMARY KEY, entity_id text NOT NULL, sequence bigint NOT NULL,
 payload jsonb NOT NULL, lease_owner text, lease_until timestamptz,
 delivered_at timestamptz, UNIQUE(entity_id,sequence));
 CREATE INDEX IF NOT EXISTS audit_outbox_pending ON audit_outbox (entity_id,sequence)
 WHERE delivered_at IS NULL`

const claim = `WITH pending AS (
 SELECT o.id FROM audit_outbox o WHERE o.delivered_at IS NULL
 AND (o.lease_until IS NULL OR o.lease_until<now())
 AND NOT EXISTS (SELECT 1 FROM audit_outbox earlier WHERE earlier.entity_id=o.entity_id AND earlier.sequence<o.sequence AND earlier.delivered_at IS NULL)
 ORDER BY o.entity_id,o.sequence FOR UPDATE SKIP LOCKED LIMIT $2)
 UPDATE audit_outbox o SET lease_owner=$1,lease_until=now()+interval '60 seconds'
 FROM pending WHERE o.id=pending.id RETURNING o.id,o.payload`

type Store struct{ DB *sql.DB }

func Enqueue(ctx context.Context, tx *sql.Tx, e event.Event, entity string, sequence int64) error {
	if e.Apex.LogType != "audit" || entity == "" || sequence < 0 {
		return errors.New("invalid audit ordering")
	}
	for _, field := range []string{"actor", "action", "target", "result", "transaction_id"} {
		value, ok := e.Attributes[field].(string)
		if !ok || value == "" || len(value) > 128 {
			return fmt.Errorf("business audit requires bounded %s", field)
		}
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err = event.Parse(b); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO audit_outbox(id,entity_id,sequence,payload) VALUES($1,$2,$3,$4)`, e.Event.ID, entity, sequence, string(b))
	return err
}
func (s Store) Relay(ctx context.Context, owner string, limit int, deliver func(context.Context, event.Event) error) (int, error) {
	if owner == "" || limit < 1 || limit > 100 {
		return 0, errors.New("invalid outbox claim")
	}
	// A unique claim token fences concurrent calls by the same worker.
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return 0, err
	}
	lease := fmt.Sprintf("%s:%x", owner, nonce)
	rows, err := s.DB.QueryContext(ctx, claim, lease, limit)
	if err != nil {
		return 0, err
	}
	type entry struct {
		id    string
		event event.Event
	}
	var entries []entry
	for rows.Next() {
		var id string
		var b []byte
		if err = rows.Scan(&id, &b); err != nil {
			break
		}
		e, eerr := event.Parse(b)
		if eerr != nil {
			err = eerr
			break
		}
		entries = append(entries, entry{id, e})
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return 0, err
	}
	delivered := 0
	for _, item := range entries {
		result, err := s.DB.ExecContext(ctx, `UPDATE audit_outbox SET lease_until=now()+interval '60 seconds' WHERE id=$1 AND lease_owner=$2 AND lease_until>now() AND delivered_at IS NULL`, item.id, lease)
		if err != nil {
			return delivered, err
		}
		if err := confirmOwnership(result); err != nil {
			return delivered, err
		}
		window, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = deliver(window, item.event)
		if err == nil {
			err = window.Err()
		}
		cancel()
		if err != nil {
			return delivered, fmt.Errorf("deliver outbox %s: %w", item.id, err)
		}
		result, err = s.DB.ExecContext(ctx, `UPDATE audit_outbox SET delivered_at=now(),lease_owner=NULL,lease_until=NULL WHERE id=$1 AND lease_owner=$2 AND lease_until>now() AND delivered_at IS NULL`, item.id, lease)
		if err != nil {
			return delivered, err
		}
		if err := confirmOwnership(result); err != nil {
			return delivered, err
		}
		delivered++
	}
	return delivered, nil
}

func confirmOwnership(result sql.Result) error {
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("outbox ownership expired; retained for replay")
	}
	return nil
}
