package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;
import com.agentmemory.testkit.MemoryStoreContractTest;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** Runs the reusable store contract against H2 and adds JDBC-only boundary tests. */
class JdbcMemoryStoreContractTest extends MemoryStoreContractTest {

    private static final Namespace NAMESPACE = new Namespace("tenant-a", "subject-a", "agent-a", null, null);

    @Override
    protected MemoryStore createStore() {
        DataSource dataSource = H2DataSourceFactory.inMemory("jdbc-memory-store-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        return new JdbcMemoryStore(dataSource, new H2Dialect());
    }

    @Test
    void acceptsTheLargestSupportedPageLimitWithoutOverflowingTheLookAheadLimit() {
        MemoryStore store = createStore();
        MemoryRecord memory = record("only", "only");
        store.append(memory).toCompletableFuture().join();

        MemoryPage page = store.query(new MemoryStoreQuery(NAMESPACE, Integer.MAX_VALUE, null))
                .toCompletableFuture().join();

        assertThat(page.records()).containsExactly(memory);
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();
    }

    @Test
    void rollsBackAnEntireRelationBatchWhenALaterDatabaseConstraintFails() throws SQLException {
        DataSource dataSource = H2DataSourceFactory.inMemory("jdbc-memory-store-rollback-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE memory_relation ADD CONSTRAINT reject_test_evidence "
                    + "CHECK (evidence_id <> 'reject')");
        }
        MemoryStore store = new JdbcMemoryStore(dataSource, new H2Dialect());
        MemoryRecord first = record("first", "first");
        MemoryRecord second = record("second", "second");
        store.append(first).toCompletableFuture().join();
        store.append(second).toCompletableFuture().join();
        MemoryRelation valid = relation(first.id(), second.id(), null);
        MemoryRelation invalid = relation(second.id(), first.id(), new MemoryId("reject"));

        assertThatThrownBy(() -> store.appendRelations(NAMESPACE, List.of(valid, invalid)).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JdbcMemoryStoreException.class);
        assertThat(store.relations(NAMESPACE).toCompletableFuture().join()).isEmpty();
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(2L);
    }

    @Test
    void ordersRelationsChronologicallyWhenCanonicalTimestampsHaveDifferentPrecision() {
        MemoryStore store = createStore();
        MemoryRecord first = record("chronological-first", "first");
        MemoryRecord second = record("chronological-second", "second");
        MemoryRelation later = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00.1Z"), null);
        MemoryRelation earlier = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00Z"), null);
        store.append(first).toCompletableFuture().join();
        store.append(second).toCompletableFuture().join();

        store.appendRelations(NAMESPACE, List.of(later, earlier)).toCompletableFuture().join();

        assertThat(store.relations(NAMESPACE).toCompletableFuture().join()).containsExactly(earlier, later);
    }

    private static MemoryRelation relation(MemoryId from, MemoryId to, MemoryId evidence) {
        return new MemoryRelation(from, to, RelationType.SUPPORTS, Instant.parse("2026-01-01T00:00:00Z"), evidence);
    }

    private static MemoryRecord record(String id, String content) {
        Instant timestamp = Instant.parse("2026-01-01T00:00:00Z");
        return new MemoryRecord(new MemoryId(id), NAMESPACE, MemoryType.SEMANTIC, MemoryScope.USER,
                MemoryRecord.LifecycleTier.LONG_TERM, MemoryStatus.ACTIVE,
                new MemoryContent(content, "text/plain"), 1.0, 1.0, timestamp, timestamp,
                null, null, Set.of(), Set.of(), 0);
    }
}
