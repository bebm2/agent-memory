package com.agentmemory.store.jdbc;

import com.agentmemory.spi.MemoryPersistenceException;

/** Stable adapter exception that retains the JDBC failure as its cause. */
public final class JdbcMemoryStoreException extends MemoryPersistenceException {

    public JdbcMemoryStoreException(String message, Throwable cause) {
        super(message, cause);
    }

    public JdbcMemoryStoreException(String message) {
        super(message);
    }
}
