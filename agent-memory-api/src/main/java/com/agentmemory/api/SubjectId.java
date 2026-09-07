package com.agentmemory.api;

import java.util.Objects;

/** Immutable internal identity for the subject to whom memory belongs. */
public record SubjectId(String value) {
    public SubjectId {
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
