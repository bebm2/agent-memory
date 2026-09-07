package com.agentmemory.api;

import java.time.Instant;
import java.util.Objects;

/** Immutable edge in the append-only memory relation graph. */
public record MemoryRelation(
        MemoryId fromId,
        MemoryId toId,
        RelationType type,
        Instant createdAt,
        MemoryId evidenceId) {

    public MemoryRelation {
        fromId = Objects.requireNonNull(fromId, "fromId must not be null");
        toId = Objects.requireNonNull(toId, "toId must not be null");
        type = Objects.requireNonNull(type, "type must not be null");
        createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
    }
}
