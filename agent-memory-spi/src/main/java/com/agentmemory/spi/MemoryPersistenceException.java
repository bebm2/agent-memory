package com.agentmemory.spi;

import java.util.Objects;

/** Stable unchecked base exception for persistence failures. */
public class MemoryPersistenceException extends RuntimeException {
    public MemoryPersistenceException(String message) {
        super(Objects.requireNonNull(message, "message must not be null"));
    }

    public MemoryPersistenceException(String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message must not be null"),
                Objects.requireNonNull(cause, "cause must not be null"));
    }

    public MemoryPersistenceException(Throwable cause) {
        super(Objects.requireNonNull(cause, "cause must not be null"));
    }
}
