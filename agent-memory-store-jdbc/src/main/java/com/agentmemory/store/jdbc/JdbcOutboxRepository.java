package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryEvent;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.OutboxMessage;
import com.agentmemory.api.OutboxStatus;
import com.agentmemory.spi.MemoryTransaction;
import com.agentmemory.spi.OutboxException;
import com.agentmemory.spi.OutboxRepository;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** JDBC Outbox persistence using the caller's explicit transaction. */
public final class JdbcOutboxRepository implements OutboxRepository {

    private final DataSource dataSource;
    private final JdbcDialect dialect;

    public JdbcOutboxRepository(DataSource dataSource, JdbcDialect dialect) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.dialect = Objects.requireNonNull(dialect, "dialect must not be null");
    }

    @Override
    public CompletionStage<MemoryEvent> append(MemoryEvent event, MemoryTransaction transaction) {
        try {
            return CompletableFuture.completedFuture(appendNow(event, transaction));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    MemoryEvent appendNow(MemoryEvent event, MemoryTransaction transaction) {
        MemoryEvent request = Objects.requireNonNull(event, "event must not be null");
        JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
        String placeholders = String.join(", ", Collections.nCopies(15, dialect.placeholder()));
        String sql = "INSERT INTO outbox_event (event_id, tenant_id, namespace_key, event_type, aggregate_id, "
                + "aggregate_version, payload, payload_hash, source_watermark, event_at, status, attempt_count, "
                + "available_at, created_at, updated_at) VALUES (" + placeholders + ")";
        try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
            int index = 1;
            statement.setString(index++, request.eventId());
            statement.setString(index++, request.namespace().tenantId());
            statement.setString(index++, NamespaceKey.value(request.namespace()));
            statement.setString(index++, request.eventType());
            statement.setString(index++, request.aggregateId());
            statement.setLong(index++, request.aggregateVersion());
            statement.setString(index++, request.payload());
            statement.setString(index++, request.payloadHash());
            statement.setLong(index++, request.sourceWatermark());
            statement.setString(index++, request.occurredAt().toString());
            statement.setString(index++, OutboxStatus.PENDING.name());
            statement.setInt(index++, 0);
            statement.setString(index++, request.occurredAt().toString());
            statement.setString(index++, request.occurredAt().toString());
            statement.setString(index, request.occurredAt().toString());
            statement.executeUpdate();
            return request;
        } catch (SQLException exception) {
            if (isDuplicateKey(exception) && matchesStoredEvent(jdbcTransaction, request)) {
                return request;
            }
            throw new OutboxException("Could not append Outbox event", exception);
        }
    }

    @Override
    public CompletionStage<List<OutboxMessage>> claimBatch(String workerId, String claimToken, int limit,
            Instant now, Instant leaseUntil, MemoryTransaction transaction) {
        try {
            return CompletableFuture.completedFuture(claimBatchNow(workerId, claimToken, limit, now, leaseUntil, transaction));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Void> markPublished(String eventId, String claimToken, Instant publishedAt,
            MemoryTransaction transaction) {
        try {
            markPublishedNow(eventId, claimToken, publishedAt, transaction);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Void> markFailed(String eventId, String claimToken, Instant availableAt,
            boolean deadLetter, MemoryTransaction transaction) {
        return markFailedAt(eventId, claimToken, availableAt, deadLetter, Instant.now(), transaction);
    }

    CompletionStage<Void> markFailedAt(String eventId, String claimToken, Instant availableAt,
                                       boolean deadLetter, Instant failedAt, MemoryTransaction transaction) {
        try {
            markFailedNow(eventId, claimToken, availableAt, deadLetter, failedAt, transaction);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    private List<OutboxMessage> claimBatchNow(String workerId, String claimToken, int limit,
                                               Instant now, Instant leaseUntil, MemoryTransaction transaction) {
        String worker = nonBlank(workerId, "workerId");
        String token = nonBlank(claimToken, "claimToken");
        if (!worker.equals(ClaimToken.workerId(token))) {
            throw new OutboxException("claimToken does not belong to workerId");
        }
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least one");
        }
        Instant claimTime = Objects.requireNonNull(now, "now must not be null");
        Instant expiry = Objects.requireNonNull(leaseUntil, "leaseUntil must not be null");
        if (!expiry.isAfter(claimTime)) {
            throw new IllegalArgumentException("leaseUntil must be after now");
        }
        JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
        List<StoredOutboxEvent> candidates = findClaimCandidates(jdbcTransaction).stream()
                .filter(candidate -> isEligible(candidate, claimTime))
                .limit(limit)
                .toList();
        List<OutboxMessage> claimed = new ArrayList<>();
        for (StoredOutboxEvent candidate : candidates) {
            if (claimed.size() == limit) {
                continue;
            }
            StoredOutboxEvent current = lockEvent(jdbcTransaction, candidate.event().eventId());
            if (current == null || !isEligible(current, claimTime)) {
                continue;
            }
            candidate = current;
            int attempts = Math.addExact(candidate.attempts(), 1);
            String sql = "UPDATE outbox_event SET status = " + dialect.placeholder()
                    + ", attempt_count = " + dialect.placeholder() + ", claimed_at = " + dialect.placeholder()
                    + ", claim_worker_id = " + dialect.placeholder() + ", claim_token = " + dialect.placeholder()
                    + ", lease_expires_at = " + dialect.placeholder() + ", updated_at = " + dialect.placeholder()
                    + " WHERE event_id = " + dialect.placeholder() + " AND status = " + dialect.placeholder();
            try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
                int index = 1;
                statement.setString(index++, OutboxStatus.CLAIMED.name());
                statement.setInt(index++, attempts);
                statement.setString(index++, claimTime.toString());
                statement.setString(index++, worker);
                statement.setString(index++, token);
                statement.setString(index++, expiry.toString());
                statement.setString(index++, claimTime.toString());
                statement.setString(index++, candidate.event().eventId());
                statement.setString(index, candidate.status().name());
                if (statement.executeUpdate() != 1) {
                    throw new OutboxException("Could not claim current Outbox event");
                }
            } catch (SQLException exception) {
                throw new OutboxException("Could not claim Outbox events", exception);
            }
            claimed.add(new OutboxMessage(candidate.event(), OutboxStatus.CLAIMED, attempts,
                    candidate.availableAt(), expiry, token));
        }
        return List.copyOf(claimed);
    }

    private void markPublishedNow(String eventId, String claimToken, Instant publishedAt,
                                  MemoryTransaction transaction) {
        Instant when = Objects.requireNonNull(publishedAt, "publishedAt must not be null");
        transitionClaim(eventId, claimToken, when, OutboxStatus.PUBLISHED, null, when, transaction);
    }

    private void markFailedNow(String eventId, String claimToken, Instant availableAt, boolean deadLetter,
                               Instant failedAt, MemoryTransaction transaction) {
        Instant retryAt = Objects.requireNonNull(availableAt, "availableAt must not be null");
        Instant when = Objects.requireNonNull(failedAt, "failedAt must not be null");
        transitionClaim(eventId, claimToken, when, deadLetter ? OutboxStatus.DEAD_LETTER : OutboxStatus.PENDING,
                retryAt, when, transaction);
    }

    private void transitionClaim(String eventId, String claimToken, Instant transitionAt, OutboxStatus target,
                                 Instant availableAt, Instant updatedAt, MemoryTransaction transaction) {
        String id = nonBlank(eventId, "eventId");
        String token = nonBlank(claimToken, "claimToken");
        String worker = ClaimToken.workerId(token);
        JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
        boolean preserveAvailability = target == OutboxStatus.PUBLISHED;
        StoredOutboxEvent current = lockEvent(jdbcTransaction, id);
        if (current == null || current.status() != OutboxStatus.CLAIMED
                || !worker.equals(ClaimToken.workerId(token))
                || !token.equals(findClaimToken(jdbcTransaction, id))
                || current.leaseUntil() == null || !current.leaseUntil().isAfter(transitionAt)) {
            throw new OutboxException("Outbox claim is stale, expired, or owned by another worker");
        }
        String sql = "UPDATE outbox_event SET status = " + dialect.placeholder()
                + ", available_at = " + (preserveAvailability ? "available_at" : dialect.placeholder())
                + ", claimed_at = NULL, claim_worker_id = NULL"
                + ", claim_token = NULL, lease_expires_at = NULL, published_at = " + dialect.placeholder()
                + ", updated_at = " + dialect.placeholder() + " WHERE event_id = " + dialect.placeholder()
                + " AND status = " + dialect.placeholder() + " AND claim_worker_id = " + dialect.placeholder()
                + " AND claim_token = " + dialect.placeholder();
        try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
            int index = 1;
            statement.setString(index++, target.name());
            if (!preserveAvailability) {
                statement.setString(index++, availableAt.toString());
            }
            statement.setString(index++, target == OutboxStatus.PUBLISHED ? transitionAt.toString() : null);
            statement.setString(index++, updatedAt.toString());
            statement.setString(index++, id);
            statement.setString(index++, OutboxStatus.CLAIMED.name());
            statement.setString(index++, worker);
            statement.setString(index, token);
            if (statement.executeUpdate() != 1) {
                throw new OutboxException("Outbox claim is stale, expired, or owned by another worker");
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not transition Outbox claim", exception);
        }
    }

    private List<StoredOutboxEvent> findClaimCandidates(JdbcMemoryTransaction transaction) {
        String sql = "SELECT event_id, tenant_id, namespace_key, event_type, aggregate_id, aggregate_version, payload, "
                + "payload_hash, source_watermark, event_at, status, attempt_count, available_at, lease_expires_at "
                + "FROM outbox_event WHERE status IN (" + dialect.placeholder() + ", " + dialect.placeholder()
                + ") ORDER BY event_id";
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, OutboxStatus.PENDING.name());
            statement.setString(2, OutboxStatus.CLAIMED.name());
            try (ResultSet result = statement.executeQuery()) {
                List<StoredOutboxEvent> events = new ArrayList<>();
                while (result.next()) {
                    events.add(readStoredEvent(result));
                }
                return events;
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not select Outbox events for claim", exception);
        }
    }

    private StoredOutboxEvent lockEvent(JdbcMemoryTransaction transaction, String eventId) {
        String sql = "SELECT event_id, tenant_id, namespace_key, event_type, aggregate_id, aggregate_version, payload, "
                + "payload_hash, source_watermark, event_at, status, attempt_count, available_at, lease_expires_at "
                + "FROM outbox_event WHERE event_id = " + dialect.placeholder() + " FOR UPDATE";
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? readStoredEvent(result) : null;
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not lock Outbox event", exception);
        }
    }

    private String findClaimToken(JdbcMemoryTransaction transaction, String eventId) {
        String sql = "SELECT claim_token FROM outbox_event WHERE event_id = " + dialect.placeholder();
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getString(1) : null;
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not read Outbox claim", exception);
        }
    }

    private StoredOutboxEvent readStoredEvent(ResultSet result) throws SQLException {
        Namespace namespace = namespace(result.getString("tenant_id"), result.getString("namespace_key"));
        MemoryEvent event = new MemoryEvent(result.getString("event_id"), result.getString("event_type"), namespace,
                result.getLong("source_watermark"), result.getString("aggregate_id"), result.getLong("aggregate_version"),
                result.getString("payload"), result.getString("payload_hash"), Instant.parse(result.getString("event_at")));
        return new StoredOutboxEvent(event, OutboxStatus.valueOf(result.getString("status")),
                result.getInt("attempt_count"), Instant.parse(result.getString("available_at")),
                result.getString("lease_expires_at") == null ? null : Instant.parse(result.getString("lease_expires_at")));
    }

    private boolean isEligible(StoredOutboxEvent event, Instant now) {
        return (event.status() == OutboxStatus.PENDING && !event.availableAt().isAfter(now))
                || (event.status() == OutboxStatus.CLAIMED && !event.leaseUntil().isAfter(now));
    }

    private Namespace namespace(String tenantId, String key) {
        String[] values = new String[4];
        int offset = 0;
        for (int index = 0; index < values.length; index++) {
            int separator = key.indexOf(':', offset);
            if (separator < 0) {
                throw new OutboxException("Stored Outbox namespace key is invalid");
            }
            int length;
            try {
                length = Integer.parseInt(key.substring(offset, separator));
            } catch (NumberFormatException exception) {
                throw new OutboxException("Stored Outbox namespace key is invalid", exception);
            }
            offset = separator + 1;
            if (length == -1) {
                values[index] = null;
            } else if (length < 0 || offset + length > key.length()) {
                throw new OutboxException("Stored Outbox namespace key is invalid");
            } else {
                values[index] = key.substring(offset, offset + length);
                offset += length;
            }
            if (index < values.length - 1) {
                if (offset >= key.length() || key.charAt(offset) != '|') {
                    throw new OutboxException("Stored Outbox namespace key is invalid");
                }
                offset++;
            }
        }
        if (offset != key.length()) {
            throw new OutboxException("Stored Outbox namespace key is invalid");
        }
        return new Namespace(tenantId, values[0], values[1], values[2], values[3]);
    }

    private static String nonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private record StoredOutboxEvent(MemoryEvent event, OutboxStatus status, int attempts,
                                     Instant availableAt, Instant leaseUntil) {
    }

    private boolean matchesStoredEvent(JdbcMemoryTransaction transaction, MemoryEvent event) {
        String sql = "SELECT tenant_id, namespace_key, event_type, aggregate_id, aggregate_version, payload, "
                + "payload_hash, source_watermark, event_at FROM outbox_event WHERE event_id = " + dialect.placeholder();
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, event.eventId());
            try (ResultSet result = statement.executeQuery()) {
                return result.next()
                        && result.getString("tenant_id").equals(event.namespace().tenantId())
                        && result.getString("namespace_key").equals(NamespaceKey.value(event.namespace()))
                        && result.getString("event_type").equals(event.eventType())
                        && result.getString("aggregate_id").equals(event.aggregateId())
                        && result.getLong("aggregate_version") == event.aggregateVersion()
                        && result.getString("payload").equals(event.payload())
                        && result.getString("payload_hash").equals(event.payloadHash())
                        && result.getLong("source_watermark") == event.sourceWatermark()
                        && result.getString("event_at").equals(event.occurredAt().toString());
            }
        } catch (SQLException exception) {
            throw new OutboxException("Could not verify existing Outbox event", exception);
        }
    }

    private JdbcMemoryTransaction transaction(MemoryTransaction transaction) {
        Objects.requireNonNull(transaction, "transaction must not be null");
        if (!(transaction instanceof JdbcMemoryTransaction jdbcTransaction)) {
            throw new OutboxException("Outbox repository requires a JdbcMemoryTransaction");
        }
        return jdbcTransaction;
    }

    private boolean isDuplicateKey(SQLException exception) {
        return "23505".equals(exception.getSQLState());
    }

}
