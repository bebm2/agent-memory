package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryTransaction;
import com.agentmemory.spi.RelationRepository;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** JDBC persistence for namespace-local append-only memory graph edges. */
public final class JdbcRelationRepository implements RelationRepository {

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final JdbcOutboxRepository outbox;
    private final MemoryEventCodec eventCodec;

    public JdbcRelationRepository(DataSource dataSource, JdbcDialect dialect) {
        this(dataSource, dialect, new JdbcOutboxRepository(dataSource, dialect), new MemoryEventCodec());
    }

    JdbcRelationRepository(DataSource dataSource, JdbcDialect dialect,
                           JdbcOutboxRepository outbox, MemoryEventCodec eventCodec) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.dialect = Objects.requireNonNull(dialect, "dialect must not be null");
        this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
        this.eventCodec = Objects.requireNonNull(eventCodec, "eventCodec must not be null");
    }

    @Override
    public CompletionStage<Void> append(Namespace namespace, List<MemoryRelation> relations, MemoryTransaction transaction) {
        try {
            Namespace request = Objects.requireNonNull(namespace, "namespace must not be null");
            List<MemoryRelation> batch = List.copyOf(Objects.requireNonNull(relations, "relations must not be null"));
            JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
            for (MemoryRelation relation : batch) {
                MemoryRelation checked = Objects.requireNonNull(relation, "relations must not contain null");
                requireEndpoint(jdbcTransaction, request, checked.fromId(), "source");
                requireEndpoint(jdbcTransaction, request, checked.toId(), "target");
            }
            List<MemoryRelation> inserted = new ArrayList<>();
            for (MemoryRelation relation : batch) {
                if (insert(jdbcTransaction, request, relation)) {
                    inserted.add(relation);
                }
            }
            if (!inserted.isEmpty()) {
                long watermark = advanceWatermark(jdbcTransaction, request, inserted.size());
                outbox.appendNow(eventCodec.forRelationsAppend(request, inserted, watermark), jdbcTransaction);
            }
            return CompletableFuture.completedFuture(null);
        } catch (SQLException exception) {
            return failed(new JdbcMemoryStoreException("Could not append memory relations", exception));
        } catch (RuntimeException exception) {
            return failed(exception);
        }
    }

    @Override
    public CompletionStage<List<MemoryRelation>> find(Namespace namespace, MemoryTransaction transaction) {
        try {
            Namespace request = Objects.requireNonNull(namespace, "namespace must not be null");
            JdbcMemoryTransaction jdbcTransaction = transaction(transaction);
            String sql = "SELECT from_memory_id, to_memory_id, relation_type, created_at, evidence_id FROM memory_relation "
                    + "WHERE tenant_id = " + dialect.placeholder() + " AND namespace_key = " + dialect.placeholder();
            List<MemoryRelation> relations = new ArrayList<>();
            try (PreparedStatement statement = jdbcTransaction.connection().prepareStatement(sql)) {
                statement.setString(1, request.tenantId());
                statement.setString(2, NamespaceKey.value(request));
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        String evidence = result.getString("evidence_id");
                        relations.add(new MemoryRelation(new MemoryId(result.getString("from_memory_id")),
                                new MemoryId(result.getString("to_memory_id")),
                                RelationType.valueOf(result.getString("relation_type")),
                                Instant.parse(result.getString("created_at")),
                                evidence.isEmpty() ? null : new MemoryId(evidence)));
                    }
                }
            }
            // Canonical Instant text is lossless but not lexically chronological when
            // fractional precision differs (for example, "...00.1Z" vs "...00Z").
            relations.sort(Comparator.comparing(MemoryRelation::createdAt)
                    .thenComparing(relation -> relation.fromId().value())
                    .thenComparing(relation -> relation.toId().value())
                    .thenComparing(relation -> relation.type().name())
                    .thenComparing(relation -> relation.evidenceId() == null ? "" : relation.evidenceId().value()));
            return CompletableFuture.completedFuture(List.copyOf(relations));
        } catch (SQLException exception) {
            return failed(new JdbcMemoryStoreException("Could not read memory relations", exception));
        } catch (RuntimeException exception) {
            return failed(exception);
        }
    }

    private void requireEndpoint(JdbcMemoryTransaction transaction, Namespace namespace, MemoryId id, String endpoint)
            throws SQLException {
        String sql = "SELECT 1 FROM memory_record WHERE tenant_id = " + dialect.placeholder()
                + " AND memory_id = " + dialect.placeholder() + namespacePredicate();
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            int index = 1;
            statement.setString(index++, namespace.tenantId());
            statement.setString(index++, id.value());
            bindNamespace(statement, index, namespace);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new MemoryStore.InvalidRelationException(
                            "relation " + endpoint + " endpoint must be appended in the requested namespace");
                }
            }
        }
    }

    private boolean insert(JdbcMemoryTransaction transaction, Namespace namespace, MemoryRelation relation) throws SQLException {
        String sql = "INSERT INTO memory_relation (tenant_id, namespace_key, from_memory_id, to_memory_id, relation_type, "
                + "created_at, evidence_id) VALUES (?,?,?,?,?,?,?)";
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, NamespaceKey.value(namespace));
            statement.setString(3, relation.fromId().value());
            statement.setString(4, relation.toId().value());
            statement.setString(5, relation.type().name());
            statement.setString(6, relation.createdAt().toString());
            statement.setString(7, relation.evidenceId() == null ? "" : relation.evidenceId().value());
            statement.executeUpdate();
            return true;
        } catch (SQLException exception) {
            if (!"23505".equals(exception.getSQLState())) {
                throw exception;
            }
            return false;
        }
    }

    private long advanceWatermark(JdbcMemoryTransaction transaction, Namespace namespace, int amount) throws SQLException {
        String update = "UPDATE memory_namespace_sequence SET current_sequence = current_sequence + "
                + dialect.placeholder() + " WHERE tenant_id = " + dialect.placeholder()
                + " AND namespace_key = " + dialect.placeholder();
        try (PreparedStatement statement = transaction.connection().prepareStatement(update)) {
            statement.setLong(1, amount);
            statement.setString(2, namespace.tenantId());
            statement.setString(3, NamespaceKey.value(namespace));
            if (statement.executeUpdate() == 1) {
                return readWatermark(transaction, namespace);
            }
        }
        String insert = "INSERT INTO memory_namespace_sequence (tenant_id, namespace_key, current_sequence) VALUES ("
                + dialect.placeholder() + ", " + dialect.placeholder() + ", " + dialect.placeholder() + ")";
        try (PreparedStatement statement = transaction.connection().prepareStatement(insert)) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, NamespaceKey.value(namespace));
            statement.setLong(3, amount);
            statement.executeUpdate();
            return amount;
        } catch (SQLException exception) {
            if (!"23505".equals(exception.getSQLState())) {
                throw exception;
            }
            try (PreparedStatement statement = transaction.connection().prepareStatement(update)) {
                statement.setLong(1, amount);
                statement.setString(2, namespace.tenantId());
                statement.setString(3, NamespaceKey.value(namespace));
                statement.executeUpdate();
            }
            return readWatermark(transaction, namespace);
        }
    }

    private long readWatermark(JdbcMemoryTransaction transaction, Namespace namespace) throws SQLException {
        String sql = "SELECT current_sequence FROM memory_namespace_sequence WHERE tenant_id = "
                + dialect.placeholder() + " AND namespace_key = " + dialect.placeholder();
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, NamespaceKey.value(namespace));
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("Namespace sequence disappeared after relation append");
                }
                return result.getLong(1);
            }
        }
    }

    private JdbcMemoryTransaction transaction(MemoryTransaction transaction) {
        Objects.requireNonNull(transaction, "transaction must not be null");
        if (!(transaction instanceof JdbcMemoryTransaction jdbcTransaction)) {
            throw new JdbcMemoryStoreException("Relation repository requires a JdbcMemoryTransaction");
        }
        return jdbcTransaction;
    }

    private String namespacePredicate() {
        return " AND subject_id = " + dialect.placeholder()
                + " AND agent_id IS NOT DISTINCT FROM " + dialect.placeholder()
                + " AND agent_group_id IS NOT DISTINCT FROM " + dialect.placeholder()
                + " AND session_id IS NOT DISTINCT FROM " + dialect.placeholder();
    }

    private void bindNamespace(PreparedStatement statement, int index, Namespace namespace) throws SQLException {
        statement.setString(index++, namespace.subjectId());
        statement.setString(index++, namespace.agentId());
        statement.setString(index++, namespace.agentGroupId());
        statement.setString(index, namespace.sessionId());
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }
}
