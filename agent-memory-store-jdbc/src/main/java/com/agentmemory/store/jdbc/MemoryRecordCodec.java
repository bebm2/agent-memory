package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HexFormat;

/** Maps the complete immutable {@link MemoryRecord} value to and from JDBC rows. */
final class MemoryRecordCodec {

    String canonicalHash(MemoryRecord record) {
        String canonical = String.join("|",
                value(record.id().value()), value(record.namespace().tenantId()), value(record.namespace().subjectId()),
                value(record.namespace().agentId()), value(record.namespace().agentGroupId()), value(record.namespace().sessionId()),
                value(record.type().name()), value(record.scope().name()), value(record.lifecycleTier().name()),
                value(record.status().name()), value(record.content().value()), value(record.content().contentType()),
                value(Double.toString(record.confidence())), value(Double.toString(record.importance())),
                value(record.occurredAt().toString()), value(record.observedAt().toString()),
                value(record.validFrom() == null ? null : record.validFrom().toString()),
                value(record.validUntil() == null ? null : record.validUntil().toString()),
                value(EvidenceIdCodec.encode(record.sourceEvidenceIds())), value(EvidenceIdCodec.encode(record.rootEvidenceIds())),
                value(Long.toString(record.version())));
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 must be available", exception);
        }
    }

    void bindInsert(PreparedStatement statement, MemoryRecord record, String contentHash, long sequence)
            throws SQLException {
        int index = 1;
        statement.setString(index++, record.namespace().tenantId());
        statement.setString(index++, NamespaceKey.value(record.namespace()));
        statement.setString(index++, record.id().value());
        statement.setString(index++, record.namespace().subjectId());
        statement.setString(index++, record.namespace().agentId());
        statement.setString(index++, record.namespace().agentGroupId());
        statement.setString(index++, record.namespace().sessionId());
        statement.setString(index++, record.type().name());
        statement.setString(index++, record.scope().name());
        statement.setString(index++, record.lifecycleTier().name());
        statement.setString(index++, record.status().name());
        statement.setString(index++, record.content().value());
        statement.setString(index++, record.content().contentType());
        statement.setString(index++, contentHash);
        statement.setDouble(index++, record.confidence());
        statement.setDouble(index++, record.importance());
        statement.setString(index++, record.occurredAt().toString());
        statement.setString(index++, record.observedAt().toString());
        statement.setString(index++, record.validFrom() == null ? null : record.validFrom().toString());
        statement.setString(index++, record.validUntil() == null ? null : record.validUntil().toString());
        statement.setString(index++, EvidenceIdCodec.encode(record.sourceEvidenceIds()));
        statement.setString(index++, EvidenceIdCodec.encode(record.rootEvidenceIds()));
        statement.setLong(index++, record.version());
        statement.setLong(index, sequence);
    }

    MemoryRecord read(ResultSet result) throws SQLException {
        Namespace namespace = new Namespace(result.getString("tenant_id"), result.getString("subject_id"),
                result.getString("agent_id"), result.getString("agent_group_id"), result.getString("session_id"));
        return new MemoryRecord(new MemoryId(result.getString("memory_id")), namespace,
                MemoryType.valueOf(result.getString("memory_type")), MemoryScope.valueOf(result.getString("scope")),
                MemoryRecord.LifecycleTier.valueOf(result.getString("lifecycle_tier")),
                MemoryStatus.valueOf(result.getString("status")),
                new MemoryContent(result.getString("content"), result.getString("content_type")),
                result.getDouble("confidence"), result.getDouble("importance"),
                timestamp(result, "occurred_at"), timestamp(result, "observed_at"),
                nullableTimestamp(result, "valid_from"), nullableTimestamp(result, "valid_until"),
                EvidenceIdCodec.decode(result.getString("source_evidence_ids")),
                EvidenceIdCodec.decode(result.getString("root_evidence_ids")), result.getLong("version"));
    }

    private Instant timestamp(ResultSet result, String column) throws SQLException {
        return Instant.parse(result.getString(column));
    }

    private Instant nullableTimestamp(ResultSet result, String column) throws SQLException {
        String value = result.getString(column);
        return value == null ? null : Instant.parse(value);
    }

    private String value(String value) {
        return value == null ? "-1:" : value.length() + ":" + value;
    }
}
