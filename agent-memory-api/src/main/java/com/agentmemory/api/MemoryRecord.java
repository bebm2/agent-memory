package com.agentmemory.api;

import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/** Immutable raw memory fact; effective status is derived by the view projector. */
public record MemoryRecord(
        MemoryId id,
        Namespace namespace,
        MemoryType type,
        MemoryScope scope,
        LifecycleTier lifecycleTier,
        MemoryStatus status,
        MemoryContent content,
        double confidence,
        double importance,
        Instant occurredAt,
        Instant observedAt,
        Instant validFrom,
        Instant validUntil,
        Set<MemoryId> sourceEvidenceIds,
        Set<MemoryId> rootEvidenceIds,
        long version) {

    /** Retention stage independent from a memory's semantic type. */
    public enum LifecycleTier {
        WORKING,
        SHORT_TERM,
        LONG_TERM
    }

    public MemoryRecord {
        id = Objects.requireNonNull(id, "id must not be null");
        namespace = Objects.requireNonNull(namespace, "namespace must not be null");
        type = Objects.requireNonNull(type, "type must not be null");
        scope = Objects.requireNonNull(scope, "scope must not be null");
        lifecycleTier = Objects.requireNonNull(lifecycleTier, "lifecycleTier must not be null");
        status = Objects.requireNonNull(status, "status must not be null");
        content = Objects.requireNonNull(content, "content must not be null");
        confidence = requireUnitInterval(confidence, "confidence");
        importance = requireUnitInterval(importance, "importance");
        occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        observedAt = Objects.requireNonNull(observedAt, "observedAt must not be null");
        if (validFrom != null && validUntil != null && validUntil.isBefore(validFrom)) {
            throw new IllegalArgumentException("validUntil must not be before validFrom");
        }
        sourceEvidenceIds = immutableIds(sourceEvidenceIds, "sourceEvidenceIds");
        rootEvidenceIds = immutableIds(rootEvidenceIds, "rootEvidenceIds");
        if (version < 0) {
            throw new IllegalArgumentException("version must not be negative");
        }
    }

    /** Returns a status-projected copy without modifying this immutable raw record. */
    public MemoryRecord withStatus(MemoryStatus projectedStatus) {
        return new MemoryRecord(id, namespace, type, scope, lifecycleTier,
                projectedStatus, content, confidence, importance, occurredAt, observedAt,
                validFrom, validUntil, sourceEvidenceIds, rootEvidenceIds, version);
    }

    private static double requireUnitInterval(double value, String name) {
        if (!Double.isFinite(value) || value < 0.0 || value > 1.0) {
            throw new IllegalArgumentException(name + " must be between 0.0 and 1.0");
        }
        return value;
    }

    private static Set<MemoryId> immutableIds(Set<MemoryId> ids, String name) {
        Objects.requireNonNull(ids, name + " must not be null");
        LinkedHashSet<MemoryId> copy = new LinkedHashSet<>(ids);
        if (copy.contains(null)) {
            throw new IllegalArgumentException(name + " must not contain null");
        }
        return Set.copyOf(copy);
    }
}
