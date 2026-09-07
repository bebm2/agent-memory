package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.Namespace;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryRepository;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;
import com.agentmemory.spi.MemoryTransaction;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** JDBC implementation of append-only tenant-qualified memory record persistence. */
public final class JdbcMemoryRepository implements MemoryRepository {

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final MemoryRecordCodec codec = new MemoryRecordCodec();
    private final JdbcOutboxRepository outbox;
    private final MemoryEventCodec eventCodec;

    public JdbcMemoryRepository(DataSource dataSource, JdbcDialect dialect) {
        this(dataSource, dialect, new JdbcOutboxRepository(dataSource, dialect), new MemoryEventCodec());
    }

    JdbcMemoryRepository(DataSource dataSource, JdbcDialect dialect,
                         JdbcOutboxRepository outbox, MemoryEventCodec eventCodec) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.dialect = Objects.requireNonNull(dialect, "dialect must not be null");
        this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
        this.eventCodec = Objects.requireNonNull(eventCodec, "eventCodec must not be null");
    }

    @Override
    public CompletionStage<MemoryRecord> append(MemoryRecord memory, MemoryTransaction transaction) {
        Objects.requireNonNull(memory, "memory must not be null");
        try {
            JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
            long currentSequence = lockNamespaceSequence(jdbcTransaction.connection(), memory.namespace());
            String hash = codec.canonicalHash(memory);
            Optional<StoredRecord> existing = findByIdentity(jdbcTransaction.connection(), memory.id(), memory.namespace());
            if (existing.isPresent()) {
                return duplicateResult(memory, hash, existing.orElseThrow());
            }
            long sequence = Math.addExact(currentSequence, 1L);
            try {
                insert(jdbcTransaction.connection(), memory, hash, sequence);
                updateNamespaceSequence(jdbcTransaction.connection(), memory.namespace(), sequence);
                outbox.appendNow(eventCodec.forMemoryAppend(memory, sequence), jdbcTransaction);
                return CompletableFuture.completedFuture(memory);
            } catch (SQLException exception) {
                if (!isDuplicateKey(exception)) {
                    throw exception;
                }
                Optional<StoredRecord> racedRecord = findByIdentity(
                        jdbcTransaction.connection(), memory.id(), memory.namespace());
                if (racedRecord.isPresent()) {
                    return duplicateResult(memory, hash, racedRecord.orElseThrow());
                }
                return failed(new MemoryStore.DuplicateMemoryException(memory.id()));
            }
        } catch (SQLException exception) {
            return failed(new JdbcMemoryStoreException("Could not append memory record", exception));
        } catch (RuntimeException exception) {
            return failed(exception);
        }
    }

    @Override
    public CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace, MemoryTransaction transaction) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(namespace, "namespace must not be null");
        try {
            return CompletableFuture.completedFuture(findByIdentity(transaction(transaction).connection(), id, namespace)
                    .map(StoredRecord::record));
        } catch (SQLException exception) {
            return failed(new JdbcMemoryStoreException("Could not read memory record", exception));
        } catch (RuntimeException exception) {
            return failed(exception);
        }
    }

    @Override
    public CompletionStage<MemoryPage> query(MemoryStoreQuery query, MemoryTransaction transaction) {
        try {
            MemoryStoreQuery request = Objects.requireNonNull(query, "query must not be null");
            JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
            MemoryCursor.Cursor cursor = request.cursor() == null
                    ? null : MemoryCursor.decode(request.cursor(), request.namespace());
            String sql = "SELECT * FROM memory_record WHERE tenant_id = " + dialect.placeholder() + namespacePredicate()
                    + (cursor == null ? "" : " AND (append_sequence > " + dialect.placeholder()
                    + " OR (append_sequence = " + dialect.placeholder() + " AND memory_id > " + dialect.placeholder() + "))")
                    + " ORDER BY append_sequence, memory_id LIMIT " + dialect.placeholder();
            java.util.List<MemoryRecord> fetched = new java.util.ArrayList<>();
            long lastSequence = 0L;
            try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
                int index = 1;
                statement.setString(index++, request.namespace().tenantId());
                index = bindNamespace(statement, index, request.namespace());
                if (cursor != null) {
                    statement.setLong(index++, cursor.sequence());
                    statement.setLong(index++, cursor.sequence());
                    statement.setString(index++, cursor.id().value());
                }
                statement.setLong(index, (long) request.limit() + 1L);
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        fetched.add(codec.read(result));
                        if (fetched.size() <= request.limit()) {
                            lastSequence = result.getLong("append_sequence");
                        }
                    }
                    boolean hasMore = fetched.size() > request.limit();
                    java.util.List<MemoryRecord> records = hasMore
                            ? new java.util.ArrayList<>(fetched.subList(0, request.limit()))
                            : fetched;
                    String nextCursor = hasMore
                            ? MemoryCursor.encode(request.namespace(), lastSequence, records.get(records.size() - 1).id())
                            : null;
                    return CompletableFuture.completedFuture(new MemoryPage(records, nextCursor, hasMore));
                }
            }
        } catch (SQLException exception) {
            return failed(new JdbcMemoryStoreException("Could not query memory records", exception));
        } catch (RuntimeException exception) {
            return failed(exception);
        }
    }

    private JdbcMemoryTransaction transaction(MemoryTransaction transaction) {
        Objects.requireNonNull(transaction, "transaction must not be null");
        if (!(transaction instanceof JdbcMemoryTransaction jdbcTransaction)) {
            throw new JdbcMemoryStoreException("Memory repository requires a JdbcMemoryTransaction");
        }
        return jdbcTransaction;
    }

    private long lockNamespaceSequence(Connection connection, Namespace namespace) throws SQLException {
        String namespaceKey = NamespaceKey.value(namespace);
        String insert = "INSERT INTO memory_namespace_sequence (tenant_id, namespace_key, current_sequence) VALUES ("
                + dialect.placeholder() + ", " + dialect.placeholder() + ", 0)";
        try (PreparedStatement statement = connection.prepareStatement(insert)) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, namespaceKey);
            statement.executeUpdate();
        } catch (SQLException exception) {
            if (!isDuplicateKey(exception)) {
                throw exception;
            }
        }
        String select = "SELECT current_sequence FROM memory_namespace_sequence WHERE tenant_id = "
                + dialect.placeholder() + " AND namespace_key = " + dialect.placeholder() + " FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(select)) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, namespaceKey);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("Namespace sequence disappeared during allocation");
                }
                return result.getLong(1);
            }
        }
    }

    private void updateNamespaceSequence(Connection connection, Namespace namespace, long sequence) throws SQLException {
        String update = "UPDATE memory_namespace_sequence SET current_sequence = " + dialect.placeholder()
                + " WHERE tenant_id = " + dialect.placeholder() + " AND namespace_key = " + dialect.placeholder();
        try (PreparedStatement statement = connection.prepareStatement(update)) {
            statement.setLong(1, sequence);
            statement.setString(2, namespace.tenantId());
            statement.setString(3, NamespaceKey.value(namespace));
            if (statement.executeUpdate() != 1) {
                throw new SQLException("Namespace sequence disappeared during allocation");
            }
        }
    }

    private void insert(Connection connection, MemoryRecord record, String hash, long sequence) throws SQLException {
        String sql = "INSERT INTO memory_record (tenant_id, namespace_key, memory_id, subject_id, agent_id, agent_group_id, session_id, "
                + "memory_type, scope, lifecycle_tier, status, content, content_type, content_hash, confidence, importance, "
                + "occurred_at, observed_at, valid_from, valid_until, source_evidence_ids, root_evidence_ids, version, append_sequence) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            codec.bindInsert(statement, record, hash, sequence);
            statement.executeUpdate();
        }
    }

    private Optional<StoredRecord> findByIdentity(Connection connection, MemoryId id, Namespace namespace) throws SQLException {
        String sql = "SELECT * FROM memory_record WHERE tenant_id = " + dialect.placeholder()
                + " AND memory_id = " + dialect.placeholder() + namespacePredicate();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            int index = 1;
            statement.setString(index++, namespace.tenantId());
            statement.setString(index++, id.value());
            index = bindNamespace(statement, index, namespace);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(new StoredRecord(codec.read(result), result.getString("content_hash")));
            }
        }
    }

    private CompletionStage<MemoryRecord> duplicateResult(MemoryRecord memory, String hash, StoredRecord existing) {
        if (existing.contentHash().equals(hash)) {
            return CompletableFuture.completedFuture(existing.record());
        }
        return failed(new MemoryStore.DuplicateMemoryException(memory.id()));
    }

    private String namespacePredicate() {
        return " AND subject_id = " + dialect.placeholder()
                + " AND agent_id IS NOT DISTINCT FROM " + dialect.placeholder()
                + " AND agent_group_id IS NOT DISTINCT FROM " + dialect.placeholder()
                + " AND session_id IS NOT DISTINCT FROM " + dialect.placeholder();
    }

    private int bindNamespace(PreparedStatement statement, int index, Namespace namespace) throws SQLException {
        statement.setString(index++, namespace.subjectId());
        statement.setString(index++, namespace.agentId());
        statement.setString(index++, namespace.agentGroupId());
        statement.setString(index, namespace.sessionId());
        return index + 1;
    }

    private boolean isDuplicateKey(SQLException exception) {
        return "23505".equals(exception.getSQLState());
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    private record StoredRecord(MemoryRecord record, String contentHash) {
    }
}
