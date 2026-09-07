package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryEvent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Creates deterministic events from immutable memory mutations. */
public final class MemoryEventCodec {

    private static final String MEMORY_APPENDED = "MEMORY_APPENDED";
    private static final String RELATIONS_APPENDED = "RELATIONS_APPENDED";
    private static final Comparator<MemoryRelation> RELATION_ORDER = Comparator
            .comparing((MemoryRelation relation) -> relation.fromId().value())
            .thenComparing(relation -> relation.toId().value())
            .thenComparing(relation -> relation.type().name())
            .thenComparing(MemoryRelation::createdAt)
            .thenComparing(relation -> relation.evidenceId() == null ? null : relation.evidenceId().value(),
                    Comparator.nullsFirst(Comparator.naturalOrder()));

    public MemoryEvent forMemoryAppend(MemoryRecord memory, long watermark) {
        MemoryRecord record = Objects.requireNonNull(memory, "memory must not be null");
        List<String> fields = new ArrayList<>();
        fields.add("memory-v1");
        fields.add(record.id().value());
        addNamespace(fields, record.namespace());
        fields.add(record.type().name());
        fields.add(record.scope().name());
        fields.add(record.lifecycleTier().name());
        fields.add(record.status().name());
        fields.add(record.content().value());
        fields.add(record.content().contentType());
        fields.add(Double.toString(record.confidence()));
        fields.add(Double.toString(record.importance()));
        fields.add(record.occurredAt().toString());
        fields.add(record.observedAt().toString());
        fields.add(instant(record.validFrom()));
        fields.add(instant(record.validUntil()));
        addEvidence(fields, record.sourceEvidenceIds());
        addEvidence(fields, record.rootEvidenceIds());
        fields.add(Long.toString(record.version()));

        String payload = canonical(fields);
        String payloadHash = sha256(payload);
        String aggregateId = canonical("memory-aggregate-v1",
                record.namespace().tenantId(), record.namespace().subjectId(), record.namespace().agentId(),
                record.namespace().agentGroupId(), record.namespace().sessionId(), record.id().value());
        return event(MEMORY_APPENDED, record.namespace(), watermark, aggregateId, record.version(),
                payload, payloadHash, record.observedAt());
    }

    public MemoryEvent forRelationsAppend(Namespace namespace, List<MemoryRelation> relations, long watermark) {
        Namespace request = Objects.requireNonNull(namespace, "namespace must not be null");
        List<MemoryRelation> batch = new ArrayList<>(Objects.requireNonNull(relations, "relations must not be null"));
        if (batch.isEmpty()) {
            throw new IllegalArgumentException("relations must not be empty");
        }
        if (batch.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("relations must not contain null");
        }
        batch.sort(RELATION_ORDER);

        List<String> fields = new ArrayList<>();
        fields.add("relations-v1");
        addNamespace(fields, request);
        fields.add(Integer.toString(batch.size()));
        for (MemoryRelation relation : batch) {
            fields.add(relation.fromId().value());
            fields.add(relation.toId().value());
            fields.add(relation.type().name());
            fields.add(relation.createdAt().toString());
            fields.add(relation.evidenceId() == null ? null : relation.evidenceId().value());
        }

        String payload = canonical(fields);
        String payloadHash = sha256(payload);
        String aggregateId = canonical("relation-batch-v1", request.tenantId(), request.subjectId(),
                request.agentId(), request.agentGroupId(), request.sessionId(), payloadHash);
        Instant occurredAt = batch.stream().map(MemoryRelation::createdAt).max(Comparator.naturalOrder()).orElseThrow();
        return event(RELATIONS_APPENDED, request, watermark, aggregateId, watermark,
                payload, payloadHash, occurredAt);
    }

    private MemoryEvent event(String eventType, Namespace namespace, long watermark, String aggregateId,
                              long aggregateVersion, String payload, String payloadHash, Instant occurredAt) {
        String eventIdentity = canonical("event-v1", eventType, namespace.tenantId(), namespace.subjectId(),
                namespace.agentId(), namespace.agentGroupId(), namespace.sessionId(), aggregateId,
                Long.toString(aggregateVersion), payloadHash);
        return new MemoryEvent(sha256(eventIdentity), eventType, namespace, watermark, aggregateId,
                aggregateVersion, payload, payloadHash, occurredAt);
    }

    private void addNamespace(List<String> fields, Namespace namespace) {
        fields.add(namespace.tenantId());
        fields.add(namespace.subjectId());
        fields.add(namespace.agentId());
        fields.add(namespace.agentGroupId());
        fields.add(namespace.sessionId());
    }

    private void addEvidence(List<String> fields, java.util.Set<MemoryId> evidenceIds) {
        List<String> sorted = evidenceIds.stream().map(MemoryId::value).sorted().toList();
        fields.add(Integer.toString(sorted.size()));
        fields.addAll(sorted);
    }

    private String canonical(List<String> fields) {
        return fields.stream().map(this::value).collect(java.util.stream.Collectors.joining("|"));
    }

    private String canonical(String... fields) {
        return canonical(java.util.Arrays.asList(fields));
    }

    private String value(String value) {
        return value == null ? "-1:" : value.length() + ":" + value;
    }

    private String instant(Instant value) {
        return value == null ? null : value.toString();
    }

    private String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 must be available", exception);
        }
    }
}
