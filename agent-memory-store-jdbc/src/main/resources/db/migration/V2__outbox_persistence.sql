-- Canonical payloads and Instants use unbounded text to preserve every byte and Instant.toString() UTC value.
CREATE TABLE IF NOT EXISTS outbox_event (
    event_id VARCHAR NOT NULL,
    tenant_id VARCHAR NOT NULL,
    namespace_key VARCHAR NOT NULL,
    event_type VARCHAR NOT NULL,
    aggregate_id VARCHAR NOT NULL,
    aggregate_version BIGINT NOT NULL,
    payload CLOB NOT NULL,
    payload_hash VARCHAR NOT NULL,
    source_watermark BIGINT NOT NULL,
    event_at VARCHAR NOT NULL,
    status VARCHAR(64) NOT NULL,
    attempt_count INTEGER NOT NULL,
    available_at VARCHAR NOT NULL,
    claimed_at VARCHAR,
    claim_worker_id VARCHAR,
    claim_token VARCHAR,
    lease_expires_at VARCHAR,
    published_at VARCHAR,
    created_at VARCHAR NOT NULL,
    updated_at VARCHAR NOT NULL,
    PRIMARY KEY (event_id)
);

CREATE INDEX IF NOT EXISTS idx_outbox_event_claim
    ON outbox_event (status, available_at, event_id);

CREATE INDEX IF NOT EXISTS idx_outbox_event_tenant_claim
    ON outbox_event (tenant_id, status, available_at, event_id);

CREATE TABLE IF NOT EXISTS processed_event (
    consumer_id VARCHAR NOT NULL,
    event_id VARCHAR NOT NULL,
    status VARCHAR(64) NOT NULL,
    result_hash VARCHAR,
    started_at VARCHAR NOT NULL,
    processed_at VARCHAR,
    lease_worker_id VARCHAR,
    lease_token VARCHAR,
    lease_expires_at VARCHAR,
    PRIMARY KEY (consumer_id, event_id)
);
