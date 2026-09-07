-- Domain strings use unbounded VARCHAR so every value accepted by the Java API is preserved.
-- Instants use canonical Instant.toString() UTC text to retain the full Instant range and nanoseconds.
-- Evidence sets use EvidenceIdCodec V1: sorted <UTF-16 length>:<canonical ID> segments.
CREATE TABLE IF NOT EXISTS memory_record (
    tenant_id VARCHAR NOT NULL,
    namespace_key VARCHAR NOT NULL,
    memory_id VARCHAR NOT NULL,
    subject_id VARCHAR NOT NULL,
    agent_id VARCHAR,
    agent_group_id VARCHAR,
    session_id VARCHAR,
    memory_type VARCHAR(64) NOT NULL,
    scope VARCHAR(64) NOT NULL,
    lifecycle_tier VARCHAR(64) NOT NULL,
    status VARCHAR(64) NOT NULL,
    content CLOB NOT NULL,
    content_type VARCHAR NOT NULL,
    content_hash VARCHAR(128) NOT NULL,
    confidence DOUBLE PRECISION NOT NULL,
    importance DOUBLE PRECISION NOT NULL,
    occurred_at VARCHAR NOT NULL,
    observed_at VARCHAR NOT NULL,
    valid_from VARCHAR,
    valid_until VARCHAR,
    source_evidence_ids CLOB NOT NULL,
    root_evidence_ids CLOB NOT NULL,
    version BIGINT NOT NULL,
    append_sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, namespace_key, memory_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_record_tenant_namespace_sequence
    ON memory_record (tenant_id, subject_id, agent_id, agent_group_id, session_id, append_sequence);

CREATE INDEX IF NOT EXISTS idx_memory_record_tenant_status_sequence
    ON memory_record (tenant_id, status, append_sequence);

CREATE TABLE IF NOT EXISTS memory_relation (
    tenant_id VARCHAR NOT NULL,
    namespace_key VARCHAR NOT NULL,
    from_memory_id VARCHAR NOT NULL,
    to_memory_id VARCHAR NOT NULL,
    relation_type VARCHAR(64) NOT NULL,
    created_at VARCHAR NOT NULL,
    evidence_id VARCHAR NOT NULL DEFAULT '',
    UNIQUE (tenant_id, namespace_key, from_memory_id, to_memory_id, relation_type, created_at, evidence_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_relation_tenant_namespace
    ON memory_relation (tenant_id, namespace_key);

CREATE TABLE IF NOT EXISTS memory_namespace_sequence (
    tenant_id VARCHAR NOT NULL,
    namespace_key VARCHAR NOT NULL,
    current_sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, namespace_key)
);
