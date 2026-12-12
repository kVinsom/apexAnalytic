package mocksite

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/outbox"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"time"

	_ "github.com/lib/pq"
)

type PostgresOrders struct{ DB *sql.DB }

func OpenOrders(ctx context.Context, dsn, site string) (PostgresOrders, error) {
	schema := ""
	switch site {
	case Primary:
		schema = "mock_primary"
	case Protected:
		schema = "mock_protected"
	default:
		return PostgresOrders{}, errors.New("unsupported mock site")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return PostgresOrders{}, errors.New("mock PostgreSQL URL is required")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		return PostgresOrders{}, err
	}
	_, err = admin.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema)
	_ = admin.Close()
	if err != nil {
		return PostgresOrders{}, fmt.Errorf("create isolated mock schema: %w", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		return PostgresOrders{}, err
	}
	db.SetMaxOpenConns(4)
	db.SetConnMaxLifetime(time.Hour)
	_, err = db.ExecContext(ctx, outbox.Schema+`;
CREATE TABLE IF NOT EXISTS mock_orders (
 id text PRIMARY KEY, status text NOT NULL CHECK (status IN ('pending', 'shipped'))
)`)
	if err != nil {
		_ = db.Close()
		return PostgresOrders{}, fmt.Errorf("bootstrap mock order database: %w", err)
	}
	return PostgresOrders{DB: db}, nil
}

func (p PostgresOrders) Change(ctx context.Context, e event.Event, rollback bool) error {
	target, ok := e.Attributes["target"].(string)
	if !ok || target == "" {
		return errors.New("missing mock order identity")
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO mock_orders VALUES ($1, 'pending') ON CONFLICT DO NOTHING`, target)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 0 {
		if rollback {
			return errors.New("rolled-back order unexpectedly exists")
		}
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `UPDATE mock_orders SET status='shipped' WHERE id=$1`, target); err != nil {
		return err
	}
	if err := outbox.Enqueue(ctx, tx, e, target, 1); err != nil {
		return err
	}
	if rollback {
		return tx.Rollback()
	}
	return tx.Commit()
}

func (p PostgresOrders) Verify(ctx context.Context, plan SitePlan) error {
	audit := plan.occurrence("audit").Envelope
	rollback := plan.occurrence("rollback-audit").Envelope
	var status string
	var payload []byte
	err := p.DB.QueryRowContext(ctx, `SELECT o.status, a.payload FROM mock_orders o
 JOIN audit_outbox a ON a.entity_id=o.id WHERE o.id=$1 AND a.id=$2`,
		audit.Event.Attributes["target"], audit.Event.Event.ID).Scan(&status, &payload)
	if err != nil {
		return err
	}
	e, err := event.Parse(payload)
	if err != nil || status != "shipped" || event.Wrap(e, audit.Received).Fingerprint != audit.Fingerprint {
		return errors.New("committed order or outbox payload differs from manifest")
	}
	var count int
	err = p.DB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM mock_orders WHERE id=$1) +
 (SELECT count(*) FROM audit_outbox WHERE id=$2 OR entity_id=$1)`,
		rollback.Event.Attributes["target"], rollback.Event.Event.ID).Scan(&count)
	if err != nil {
		return err
	}
	if count != 0 {
		return errors.New("rolled-back order or audit persisted")
	}
	return nil
}
