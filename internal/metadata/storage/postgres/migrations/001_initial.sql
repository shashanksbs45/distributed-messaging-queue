-- 001_initial.sql
-- Creates the core tables for the Metadata Service.
-- Run with: psql $DB_DSN -f 001_initial.sql

BEGIN;

-- gen_random_uuid() requires pgcrypto on Postgres < 13.
-- On Postgres 13+ it is a built-in; the extension creation is harmless either way.
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- --------------------------------------------------------------------------
-- queues
-- One row per named queue. Partition assignments and consumer offsets
-- reference this table and cascade on delete.
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS queues (
    id                    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name                  TEXT        NOT NULL UNIQUE,
    partition_count       INT         NOT NULL DEFAULT 1 CHECK (partition_count >= 1),
    replication_factor    INT         NOT NULL DEFAULT 1 CHECK (replication_factor >= 1),
    retention_ttl_seconds INT         NOT NULL DEFAULT 86400 CHECK (retention_ttl_seconds > 0),
    dlq_name              TEXT        NOT NULL DEFAULT '',
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- --------------------------------------------------------------------------
-- broker_nodes
-- Registered broker instances. The Metadata Service populates this table
-- via heartbeat registration and marks brokers unhealthy on timeout.
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS broker_nodes (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    address           TEXT        NOT NULL UNIQUE,
    last_heartbeat_at TIMESTAMPTZ,
    -- status values: healthy | unhealthy | unknown
    status            TEXT        NOT NULL DEFAULT 'unknown'
);

-- --------------------------------------------------------------------------
-- partition_assignments
-- Maps each (queue, partition_index) to a primary broker and zero or more
-- replica brokers. Deleted automatically when the parent queue is removed.
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS partition_assignments (
    queue_id           UUID   NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
    partition_index    INT    NOT NULL CHECK (partition_index >= 0),
    primary_broker_id  UUID   REFERENCES broker_nodes(id) ON DELETE SET NULL,
    replica_broker_ids UUID[] NOT NULL DEFAULT '{}',
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (queue_id, partition_index)
);

-- --------------------------------------------------------------------------
-- consumer_group_offsets
-- Tracks the last committed offset per (queue, partition, consumer_group)
-- tuple. Each consumer group independently advances its own offset.
-- Deleted automatically when the parent queue is removed.
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS consumer_group_offsets (
    queue_id         UUID   NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
    partition_index  INT    NOT NULL CHECK (partition_index >= 0),
    consumer_group   TEXT   NOT NULL,
    committed_offset BIGINT NOT NULL DEFAULT 0 CHECK (committed_offset >= 0),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (queue_id, partition_index, consumer_group)
);

-- --------------------------------------------------------------------------
-- Indexes
-- queues.name already has an implicit unique index from the UNIQUE constraint.
-- These additional indexes cover the hot read paths used by the Metadata Service.
-- --------------------------------------------------------------------------

-- Speeds up lookups of all partitions belonging to a queue (used on every
-- broker routing query and on queue deletion before CASCADE fires).
CREATE INDEX IF NOT EXISTS idx_partition_assignments_queue_id
    ON partition_assignments (queue_id);

-- Speeds up offset lookups scoped to a consumer group across all partitions of
-- a queue (used by GET /internal/v1/offsets/{queue}/{group}).
CREATE INDEX IF NOT EXISTS idx_consumer_group_offsets_queue_group
    ON consumer_group_offsets (queue_id, consumer_group);

COMMIT;
