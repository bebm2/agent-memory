package com.agentmemory.api;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/** Immutable namespace-targeted request for effective, scope-filtered memory. */
public record MemoryQuery(Namespace namespace, Set<MemoryScope> scopes, int limit) {
    public MemoryQuery {
        namespace = Objects.requireNonNull(namespace, "namespace must not be null");
        Objects.requireNonNull(scopes, "scopes must not be null");
        LinkedHashSet<MemoryScope> scopeCopy = new LinkedHashSet<>(scopes);
        if (scopeCopy.isEmpty()) {
            throw new IllegalArgumentException("scopes must not be empty");
        }
        if (scopeCopy.contains(null)) {
            throw new IllegalArgumentException("scopes must not contain null");
        }
        scopes = Set.copyOf(scopeCopy);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least one");
        }
    }

    public MemoryQuery(Namespace namespace, Set<MemoryScope> scopes) {
        this(namespace, scopes, Integer.MAX_VALUE);
    }

    public static MemoryQuery all(Namespace namespace) {
        return new MemoryQuery(namespace, Set.of(MemoryScope.values()), Integer.MAX_VALUE);
    }
}
