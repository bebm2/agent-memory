package com.agentmemory.store.jdbc;

import com.agentmemory.spi.MemoryTransaction;
import com.agentmemory.spi.OutboxException;
import com.agentmemory.spi.ProcessedEventRepository;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** JDBC processed-event ledger using the caller's explicit transaction. */
public final class JdbcProcessedEventRepository implements ProcessedEventRepository {

    private final DataSource dataSource;
    private final JdbcDialect dialect;

    public JdbcProcessedEventRepository(DataSource dataSource, JdbcDialect dialect) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.dialect = Objects.requireNonNull(dialect, "dialect must not be null");
    }

    @Override
    public CompletionStage<Boolean> begin(String consumerId, String eventId, Instant startedAt,
                                          MemoryTransaction transaction) {
        try {
            return CompletableFuture.completedFuture(beginNow(consumerId, eventId, startedAt, transaction));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Void> markProcessed(String consumerId, String eventId, String resultHash,
                                                Instant processedAt, MemoryTransaction transaction) {
        try {
            markProcessedNow(consumerId, eventId, resultHash, processedAt, transaction);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    private boolean beginNow(String consumerId, String eventId, Instant startedAt, MemoryTransaction transaction) {
        String consumer = nonBlank(consumerId, "consumerId");
        String event = nonBlank(eventId, "eventId");
        Instant started = Objects.requireNonNull(startedAt, "startedAt must not be null");
        JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
        String sql = "INSERT INTO processed_event (consumer_id, event_id, status, started_at) VALUES ("
                + dialect.placeholder() + ", " + dialect.placeholder() + ", " + dialect.placeholder() + ", "
                + dialect.placeholder() + ")";
        try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
            statement.setString(1, consumer);
            statement.setString(2, event);
            statement.setString(3, "IN_PROGRESS");
            statement.setString(4, started.toString());
            statement.executeUpdate();
            return true;
        } catch (SQLException exception) {
            if (isDuplicateKey(exception)) {
                return false;
            }
            throw new OutboxException("Could not begin processed event", exception);
        }
    }

    private void markProcessedNow(String consumerId, String eventId, String resultHash, Instant processedAt,
                                  MemoryTransaction transaction) {
        String consumer = nonBlank(consumerId, "consumerId");
        String event = nonBlank(eventId, "eventId");
        String hash = nonBlank(resultHash, "resultHash");
        Instant processed = Objects.requireNonNull(processedAt, "processedAt must not be null");
        JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
        StoredProcessedEvent stored = findForUpdate(jdbcTransaction, consumer, event);
        if (stored == null) {
            throw new OutboxException("Cannot mark missing processed event");
        }
        if ("PROCESSED".equals(stored.status())) {
            if (hash.equals(stored.resultHash()) && processed.equals(stored.processedAt())) {
                return;
            }
            throw new OutboxException("Cannot overwrite conflicting processed event evidence");
        }
        if (!"IN_PROGRESS".equals(stored.status())) {
            throw new OutboxException("Cannot mark processed event in status " + stored.status());
        }
        String sql = "UPDATE processed_event SET status = " + dialect.placeholder() + ", result_hash = "
                + dialect.placeholder() + ", processed_at = " + dialect.placeholder() + " WHERE consumer_id = "
                + dialect.placeholder() + " AND event_id = " + dialect.placeholder() + " AND status = "
                + dialect.placeholder();
        try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
            statement.setString(1, "PROCESSED");
            statement.setString(2, hash);
            statement.setString(3, processed.toString());
            statement.setString(4, consumer);
            statement.setString(5, event);
            statement.setString(6, "IN_PROGRESS");
            if (statement.executeUpdate() != 1) {
                throw new OutboxException("Could not mark the current processed event");
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not mark processed event", exception);
        }
    }

    private StoredProcessedEvent findForUpdate(JdbcMemoryTransaction transaction, String consumerId, String eventId) {
        String sql = "SELECT status, result_hash, processed_at FROM processed_event WHERE consumer_id = "
                + dialect.placeholder() + " AND event_id = " + dialect.placeholder() + " FOR UPDATE";
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, consumerId);
            statement.setString(2, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                return new StoredProcessedEvent(result.getString("status"), result.getString("result_hash"),
                        nullableInstant(result.getString("processed_at")));
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not find processed event", exception);
        }
    }

    private JdbcMemoryTransaction transaction(MemoryTransaction transaction) {
        Objects.requireNonNull(transaction, "transaction must not be null");
        if (!(transaction instanceof JdbcMemoryTransaction jdbcTransaction)) {
            throw new OutboxException("Processed-event repository requires a JdbcMemoryTransaction");
        }
        return jdbcTransaction;
    }

    private String nonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private Instant nullableInstant(String value) {
        return value == null ? null : Instant.parse(value);
    }

    private boolean isDuplicateKey(SQLException exception) {
        return "23505".equals(exception.getSQLState());
    }

    private record StoredProcessedEvent(String status, String resultHash, Instant processedAt) {
    }
}
