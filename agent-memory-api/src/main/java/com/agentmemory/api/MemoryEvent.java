package com.agentmemory.api;

import java.time.Instant;
import java.util.Objects;

/** Immutable, persistence-neutral event emitted by a memory mutation. */
public record MemoryEvent(String eventId, String eventType, Namespace namespace,
                          long sourceWatermark, String aggregateId, long aggregateVersion,
                          String payload, String payloadHash, Instant occurredAt) {
    public MemoryEvent {
        eventId = nonBlank(eventId, "eventId");
        eventType = nonBlank(eventType, "eventType");
        namespace = Objects.requireNonNull(namespace, "namespace must not be null");
        aggregateId = nonBlank(aggregateId, "aggregateId");
        payload = Objects.requireNonNull(payload, "payload must not be null");
        payloadHash = nonBlank(payloadHash, "payloadHash");
        occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (sourceWatermark < 0) throw new IllegalArgumentException("sourceWatermark must not be negative");
        if (aggregateVersion < 0) throw new IllegalArgumentException("aggregateVersion must not be negative");
    }
    private static String nonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) throw new IllegalArgumentException(name + " must not be blank");
        return value;
    }
}
