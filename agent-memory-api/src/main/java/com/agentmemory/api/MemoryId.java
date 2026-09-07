package com.agentmemory.api;

import java.util.Objects;

/** Canonical identifier of a memory record. */
public record MemoryId(String value) {
    public MemoryId {
        value = requireNonBlank(value, "value");
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
