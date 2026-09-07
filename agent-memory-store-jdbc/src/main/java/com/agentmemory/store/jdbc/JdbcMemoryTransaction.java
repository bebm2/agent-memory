package com.agentmemory.store.jdbc;

import com.agentmemory.spi.MemoryTransaction;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** Owns a single JDBC connection and completes its transaction exactly once. */
public final class JdbcMemoryTransaction implements MemoryTransaction {

    private final Connection connection;
    private boolean completed;
    private boolean closed;

    private JdbcMemoryTransaction(Connection connection) {
        this.connection = connection;
    }

    public static JdbcMemoryTransaction open(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        try {
            Connection connection = dataSource.getConnection();
            try {
                connection.setAutoCommit(false);
                return new JdbcMemoryTransaction(connection);
            } catch (SQLException exception) {
                try {
                    connection.close();
                } catch (SQLException closeFailure) {
                    exception.addSuppressed(closeFailure);
                }
                throw exception;
            }
        } catch (SQLException exception) {
            throw new JdbcMemoryStoreException("Could not open JDBC memory transaction", exception);
        }
    }

    @Override
    public synchronized CompletionStage<Long> commit() {
        if (completed || closed) {
            return failed(new JdbcMemoryStoreException("JDBC memory transaction is already completed"));
        }
        try {
            connection.commit();
            completed = true;
            return CompletableFuture.completedFuture(0L);
        } catch (SQLException exception) {
            completed = true;
            rollbackAfterFailure(exception);
            return failed(new JdbcMemoryStoreException("Could not commit JDBC memory transaction", exception));
        }
    }

    @Override
    public synchronized CompletionStage<Void> rollback() {
        if (completed || closed) {
            return failed(new JdbcMemoryStoreException("JDBC memory transaction is already completed"));
        }
        try {
            connection.rollback();
            completed = true;
            return CompletableFuture.completedFuture(null);
        } catch (SQLException exception) {
            completed = true;
            return failed(new JdbcMemoryStoreException("Could not roll back JDBC memory transaction", exception));
        }
    }

    synchronized Connection connection() {
        if (completed || closed) {
            throw new JdbcMemoryStoreException("JDBC memory transaction is already completed");
        }
        return connection;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        RuntimeException failure = null;
        if (!completed) {
            try {
                connection.rollback();
            } catch (SQLException exception) {
                failure = new JdbcMemoryStoreException("Could not roll back JDBC memory transaction", exception);
            }
            completed = true;
        }
        try {
            connection.close();
        } catch (SQLException exception) {
            JdbcMemoryStoreException closeFailure = new JdbcMemoryStoreException(
                    "Could not close JDBC memory transaction", exception);
            if (failure != null) {
                failure.addSuppressed(closeFailure);
            } else {
                failure = closeFailure;
            }
        } finally {
            closed = true;
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void rollbackAfterFailure(SQLException originalFailure) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            originalFailure.addSuppressed(rollbackFailure);
        }
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }
}
