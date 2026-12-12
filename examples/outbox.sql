-- PostgreSQL source integration: execute business mutation and INSERT together.
CREATE TABLE audit_outbox (
  id text PRIMARY KEY,
  entity_id text NOT NULL,
  sequence bigint NOT NULL,
  payload jsonb NOT NULL,
  lease_owner text,
  lease_until timestamptz,
  delivered_at timestamptz,
  UNIQUE(entity_id, sequence)
);
CREATE INDEX IF NOT EXISTS audit_outbox_pending ON audit_outbox (entity_id, sequence)
WHERE delivered_at IS NULL;
-- Claim at most 100 events in a transaction; only the earliest undelivered
-- entity sequence can be claimed. Bind $1 to a fresh worker/claim UUID.
WITH pending AS (
  SELECT o.id FROM audit_outbox o
  WHERE o.delivered_at IS NULL
    AND (o.lease_until IS NULL OR o.lease_until < now())
    AND NOT EXISTS (SELECT 1 FROM audit_outbox earlier
      WHERE earlier.entity_id=o.entity_id AND earlier.sequence<o.sequence
      AND earlier.delivered_at IS NULL)
  ORDER BY o.entity_id,o.sequence FOR UPDATE SKIP LOCKED LIMIT 100
)
UPDATE audit_outbox o SET lease_owner=$1, lease_until=now()+interval '60 seconds'
FROM pending WHERE o.id=pending.id RETURNING o.id,o.payload;
-- Commit claim. Send stable payload through the source's durable collector.
-- Before each send, renew a still-owned lease and require one updated row.
UPDATE audit_outbox SET lease_until=now()+interval '60 seconds'
WHERE id=$2 AND lease_owner=$1 AND lease_until>now() AND delivered_at IS NULL;
-- Bound the delivery callback to 30 seconds.
-- Only after CENTRAL Kafka acknowledgement (not an unacknowledged local enqueue):
UPDATE audit_outbox SET delivered_at=now(),lease_owner=NULL,lease_until=NULL
WHERE id=$2 AND lease_owner=$1 AND lease_until>now() AND delivered_at IS NULL;
-- Expired leases are reclaimable. A late worker cannot mark a newer claim.
-- Delete only confirmed rows older than source audit retention after archival.
