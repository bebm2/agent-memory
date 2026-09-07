package com.agentmemory.api;

import java.util.Objects;

/** Immutable payload and media type stored in a memory record. */
public record MemoryContent(String value, String contentType) {
    public MemoryContent {
        value = requireNonBlank(value, "value");
        contentType = requireNonBlank(contentType, "contentType");
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
