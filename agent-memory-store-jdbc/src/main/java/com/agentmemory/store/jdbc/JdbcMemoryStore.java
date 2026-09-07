package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** Transactional JDBC adapter for the complete MemoryStore SPI. */
public final class JdbcMemoryStore implements MemoryStore {

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final JdbcMemoryRepository memories;
    private final JdbcRelationRepository relations;

    public JdbcMemoryStore(DataSource dataSource, JdbcDialect dialect) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.dialect = Objects.requireNonNull(dialect, "dialect must not be null");
        JdbcOutboxRepository outbox = new JdbcOutboxRepository(dataSource, dialect);
        MemoryEventCodec eventCodec = new MemoryEventCodec();
        this.memories = new JdbcMemoryRepository(dataSource, dialect, outbox, eventCodec);
        this.relations = new JdbcRelationRepository(dataSource, dialect, outbox, eventCodec);
    }

    @Override
    public CompletionStage<MemoryRecord> append(MemoryRecord memory) {
        return transact(transaction -> memories.append(memory, transaction));
    }

    @Override
    public CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace) {
        return transact(transaction -> memories.get(id, namespace, transaction));
    }

    @Override
    public CompletionStage<MemoryPage> query(MemoryStoreQuery query) {
        return transact(transaction -> memories.query(query, transaction));
    }

    @Override
    public CompletionStage<Void> appendRelations(Namespace namespace, List<MemoryRelation> relationBatch) {
        return transact(transaction -> relations.append(namespace, relationBatch, transaction));
    }

    @Override
    public CompletionStage<List<MemoryRelation>> relations(Namespace namespace) {
        return transact(transaction -> relations.find(namespace, transaction));
    }

    @Override
    public CompletionStage<Long> watermark(Namespace namespace) {
        return transact(transaction -> {
            try {
                Objects.requireNonNull(namespace, "namespace must not be null");
                String sql = "SELECT current_sequence FROM memory_namespace_sequence WHERE tenant_id = "
                        + dialect.placeholder() + " AND namespace_key = " + dialect.placeholder();
                try (PreparedStatement statement = transaction.connection().prepareStatement(sql)) {
                    statement.setString(1, namespace.tenantId());
                    statement.setString(2, NamespaceKey.value(namespace));
                    try (ResultSet result = statement.executeQuery()) {
                        return CompletableFuture.completedFuture(result.next() ? result.getLong(1) : 0L);
                    }
                }
            } catch (SQLException exception) {
                return CompletableFuture.failedFuture(new JdbcMemoryStoreException("Could not read memory watermark", exception));
            } catch (RuntimeException exception) {
                return CompletableFuture.failedFuture(exception);
            }
        });
    }

    private <T> CompletionStage<T> transact(Work<T> work) {
        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            T value = work.run(transaction).toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
            return CompletableFuture.completedFuture(value);
        } catch (CompletionException exception) {
            Throwable failure = exception.getCause() == null ? exception : exception.getCause();
            for (Throwable cleanupFailure : exception.getSuppressed()) {
                failure.addSuppressed(cleanupFailure);
            }
            return CompletableFuture.failedFuture(failure);
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    @FunctionalInterface
    private interface Work<T> {
        CompletionStage<T> run(JdbcMemoryTransaction transaction);
    }
}
