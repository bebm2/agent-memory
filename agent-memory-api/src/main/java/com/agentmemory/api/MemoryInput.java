package com.agentmemory.api;

import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/** Immutable caller-supplied facts for appending one explicit memory record. */
public record MemoryInput(
        MemoryId id,
        MemoryType type,
        MemoryScope scope,
        MemoryRecord.LifecycleTier lifecycleTier,
        MemoryContent content,
        double confidence,
        double importance,
        Instant occurredAt,
        Instant validFrom,
        Instant validUntil,
        Set<MemoryId> sourceEvidenceIds,
        Set<MemoryId> rootEvidenceIds,
        long version) {

    public MemoryInput {
        id = Objects.requireNonNull(id, "id must not be null");
        type = Objects.requireNonNull(type, "type must not be null");
        scope = Objects.requireNonNull(scope, "scope must not be null");
        lifecycleTier = Objects.requireNonNull(lifecycleTier, "lifecycleTier must not be null");
        content = Objects.requireNonNull(content, "content must not be null");
        confidence = requireUnitInterval(confidence, "confidence");
        importance = requireUnitInterval(importance, "importance");
        occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (validFrom != null && validUntil != null && validUntil.isBefore(validFrom)) {
            throw new IllegalArgumentException("validUntil must not be before validFrom");
        }
        sourceEvidenceIds = immutableIds(sourceEvidenceIds, "sourceEvidenceIds");
        rootEvidenceIds = immutableIds(rootEvidenceIds, "rootEvidenceIds");
        if (version < 0) {
            throw new IllegalArgumentException("version must not be negative");
        }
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
