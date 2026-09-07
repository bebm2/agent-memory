package com.agentmemory.spi;

import com.agentmemory.api.Namespace;

import java.util.Objects;

/** Namespace-bound, cursor-based request for raw memory records. */
public record MemoryStoreQuery(Namespace namespace, int limit, String cursor) {
    public MemoryStoreQuery {
        namespace = Objects.requireNonNull(namespace, "namespace must not be null");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least one");
        }
        if (cursor != null && cursor.isBlank()) {
            throw new IllegalArgumentException("cursor must not be blank");
        }
    }
}
