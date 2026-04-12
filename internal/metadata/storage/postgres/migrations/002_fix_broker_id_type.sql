-- 002_fix_broker_id_type.sql
-- Changes broker_nodes.id from UUID to TEXT so brokers can use their
-- configured BROKER_ID (e.g. "broker-0") as the stable primary key.
-- Also updates partition_assignments to match.
--
-- Run with: psql $DB_DSN -f 002_fix_broker_id_type.sql

BEGIN;

-- Drop the FK from partition_assignments before altering broker_nodes.
ALTER TABLE partition_assignments
    DROP CONSTRAINT IF EXISTS partition_assignments_primary_broker_id_fkey;

-- Widen the partition columns to TEXT so they can hold the broker's
-- configured string ID instead of a database-generated UUID.
ALTER TABLE partition_assignments
    ALTER COLUMN primary_broker_id TYPE TEXT USING NULL,
    ALTER COLUMN replica_broker_ids TYPE TEXT[] USING ARRAY[]::TEXT[];

-- Recreate broker_nodes with a TEXT primary key.  Existing rows (if any)
-- are dropped — this is a dev-time migration and the table is populated
-- entirely from broker heartbeats at runtime.
DROP TABLE IF EXISTS broker_nodes;

CREATE TABLE broker_nodes (
    -- Matches the BROKER_ID env var (e.g. "broker-0", "broker-1").
    -- Stable across restarts; assigned by the operator / K8s StatefulSet.
    id                TEXT        PRIMARY KEY,
    address           TEXT        NOT NULL UNIQUE,
    -- "healthy" | "unhealthy"
    status            TEXT        NOT NULL DEFAULT 'healthy',
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Re-add the FK (nullable: a partition can temporarily have no primary during
-- failover until the healthcheck promotes a replica).
ALTER TABLE partition_assignments
    ADD CONSTRAINT partition_assignments_primary_broker_id_fkey
    FOREIGN KEY (primary_broker_id) REFERENCES broker_nodes(id) ON DELETE SET NULL;

COMMIT;
