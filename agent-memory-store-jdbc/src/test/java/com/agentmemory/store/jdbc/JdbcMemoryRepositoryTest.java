package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.spi.MemoryStore;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcMemoryRepositoryTest {

    private DataSource dataSource;
    private JdbcMemoryRepository repository;

    @BeforeEach
    void setUp() {
        dataSource = H2DataSourceFactory.inMemory("jdbc-memory-repository-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        repository = new JdbcMemoryRepository(dataSource, new H2Dialect());
    }

    @Test
    void appendsAndReadsEveryMemoryRecordFieldWithinItsNamespace() {
        MemoryRecord record = record("memory-1", namespace("tenant-a"));

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.append(record, transaction).toCompletableFuture().join()).isEqualTo(record);
            transaction.commit().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            MemoryRecord loaded = repository.get(record.id(), record.namespace(), transaction)
                    .toCompletableFuture().join().orElseThrow();

            assertThat(loaded).isEqualTo(record);
            assertThat(loaded.sourceEvidenceIds()).isUnmodifiable();
            assertThat(loaded.rootEvidenceIds()).isUnmodifiable();
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void returnsExistingRecordWhenAnEqualIdentityIsReplayed() {
        MemoryRecord record = record("memory-2", namespace("tenant-a"));
        appendAndCommit(record);

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.append(record, transaction).toCompletableFuture().join()).isEqualTo(record);
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void doesNotAdvanceNamespaceSequenceWhenAnEqualIdentityIsReplayed() throws SQLException {
        Namespace namespace = namespace("tenant-a");
        MemoryRecord first = record("memory-sequence-1", namespace);
        MemoryRecord second = record("memory-sequence-2", namespace);
        appendAndCommit(first);

        appendAndCommit(first);
        appendAndCommit(second);

        assertThat(appendSequence(second.id(), namespace)).isEqualTo(2L);
    }

    @Test
    void concurrentEqualAppendsDoNotAdvanceTheNamespaceSequence() throws Exception {
        Namespace namespace = namespace("tenant-a");
        MemoryRecord record = record("concurrent-replay", namespace);
        CountDownLatch replayReachedSequenceAllocation = new CountDownLatch(1);
        DataSource signallingDataSource = signallingDataSource(dataSource, replayReachedSequenceAllocation);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (JdbcMemoryTransaction first = JdbcMemoryTransaction.open(dataSource)) {
            repository.append(record, first).toCompletableFuture().join();
            Future<?> replay = executor.submit(() -> {
                try (JdbcMemoryTransaction second = JdbcMemoryTransaction.open(signallingDataSource)) {
                    repository.append(record, second).toCompletableFuture().join();
                    second.commit().toCompletableFuture().join();
                }
            });
            assertThat(replayReachedSequenceAllocation.await(5, TimeUnit.SECONDS)).isTrue();

            first.commit().toCompletableFuture().join();
            replay.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        assertThat(namespaceSequence(namespace)).isEqualTo(1L);
        assertThat(appendSequence(record.id(), namespace)).isEqualTo(1L);
    }

    @Test
    void roundTripsDomainStringsLongerThanLegacyVarcharLimits() {
        String longValue = "value-" + "x".repeat(512);
        Namespace namespace = new Namespace("tenant-" + longValue, "subject-" + longValue,
                "agent-" + longValue, "group-" + longValue, "session-" + longValue);
        MemoryRecord record = new MemoryRecord(new MemoryId("memory-" + longValue), namespace,
                MemoryType.SEMANTIC, MemoryScope.AGENT, MemoryRecord.LifecycleTier.LONG_TERM,
                MemoryStatus.ACTIVE, new MemoryContent("A durable fact", "type/" + longValue),
                0.8, 0.6, Instant.parse("2026-09-03T08:15:30Z"),
                Instant.parse("2026-09-03T08:16:30Z"), null, null,
                Set.of(new MemoryId("source-" + longValue)), Set.of(new MemoryId("root-" + longValue)), 7);

        appendAndCommit(record);

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.get(record.id(), namespace, transaction).toCompletableFuture().join()).contains(record);
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void roundTripsNanosecondAndExtremeInstantValuesLosslessly() {
        MemoryRecord record = new MemoryRecord(new MemoryId("instant-boundaries"), namespace("tenant-a"),
                MemoryType.SEMANTIC, MemoryScope.AGENT, MemoryRecord.LifecycleTier.LONG_TERM,
                MemoryStatus.ACTIVE, new MemoryContent("A durable fact", "text/plain"), 0.8, 0.6,
                Instant.MIN, Instant.MAX, Instant.parse("2026-09-03T08:15:30.123456789Z"), Instant.MAX,
                Set.of(), Set.of(), 7);

        appendAndCommit(record);

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.get(record.id(), record.namespace(), transaction)
                    .toCompletableFuture().join()).contains(record);
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void rejectsSameIdentityWithDifferentImmutableMetadata() {
        MemoryRecord original = record("memory-3", namespace("tenant-a"));
        appendAndCommit(original);
        MemoryRecord changed = new MemoryRecord(original.id(), original.namespace(), original.type(),
                original.scope(), original.lifecycleTier(), MemoryStatus.RETRACTED, original.content(),
                original.confidence(), original.importance(), original.occurredAt(), original.observedAt(),
                original.validFrom(), original.validUntil(), original.sourceEvidenceIds(), original.rootEvidenceIds(),
                original.version());

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThatThrownBy(() -> repository.append(changed, transaction).toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(MemoryStore.DuplicateMemoryException.class);
            transaction.rollback().toCompletableFuture().join();
        }
    }

    @Test
    void isolatesSameMemoryIdAcrossTenants() {
        MemoryRecord tenantA = record("memory-4", namespace("tenant-a"));
        MemoryRecord tenantB = record("memory-4", namespace("tenant-b"));
        appendAndCommit(tenantA);
        appendAndCommit(tenantB);

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.get(tenantA.id(), tenantA.namespace(), transaction)
                    .toCompletableFuture().join()).contains(tenantA);
            assertThat(repository.get(tenantB.id(), tenantB.namespace(), transaction)
                    .toCompletableFuture().join()).contains(tenantB);
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void doesNotReadSameTenantRecordsThroughDifferentNamespaceDimensions() {
        Namespace firstNamespace = new Namespace("tenant-a", "subject-1", "agent-1", "group-1", "session-1");
        Namespace secondNamespace = new Namespace("tenant-a", "subject-2", "agent-2", "group-2", "session-2");
        MemoryRecord first = record("memory-namespace-1", firstNamespace);
        MemoryRecord second = record("memory-namespace-2", secondNamespace);
        appendAndCommit(first);
        appendAndCommit(second);

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.get(first.id(), secondNamespace, transaction).toCompletableFuture().join()).isEmpty();
            assertThat(repository.get(second.id(), firstNamespace, transaction).toCompletableFuture().join()).isEmpty();
            transaction.commit().toCompletableFuture().join();
        }
    }

    @Test
    void rollsBackEarlierInsertWhenLaterInsertFails() throws SQLException {
        MemoryRecord retained = record("memory-5", namespace("tenant-a"));
        MemoryRecord invalid = record("reject-test-memory", namespace("tenant-a"));
        try (Connection connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE memory_record ADD CONSTRAINT reject_test_memory "
                    + "CHECK (memory_id <> 'reject-test-memory')");
        }

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            repository.append(retained, transaction).toCompletableFuture().join();
            assertThatThrownBy(() -> repository.append(invalid, transaction).toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(JdbcMemoryStoreException.class);
            transaction.rollback().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(repository.get(retained.id(), retained.namespace(), transaction)
                    .toCompletableFuture().join()).isEmpty();
            transaction.commit().toCompletableFuture().join();
        }
    }

    private void appendAndCommit(MemoryRecord record) {
        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            repository.append(record, transaction).toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }
    }

    private long appendSequence(MemoryId id, Namespace namespace) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.prepareStatement("SELECT append_sequence FROM memory_record "
                     + "WHERE tenant_id = ? AND memory_id = ?")) {
            statement.setString(1, namespace.tenantId());
            statement.setString(2, id.value());
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private long namespaceSequence(Namespace namespace) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.prepareStatement("SELECT current_sequence FROM memory_namespace_sequence "
                     + "WHERE tenant_id = ?")) {
            statement.setString(1, namespace.tenantId());
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private DataSource signallingDataSource(DataSource delegate, CountDownLatch sequenceAllocationReached) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, arguments) -> {
                    Object result = invoke(method, delegate, arguments);
                    if (result instanceof Connection connection) {
                        return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                                new Class<?>[] {Connection.class}, (connectionProxy, connectionMethod, connectionArguments) -> {
                                    if (connectionMethod.getName().equals("prepareStatement")
                                            && connectionArguments != null
                                            && connectionArguments[0] instanceof String sql
                                            && sql.startsWith("INSERT INTO memory_namespace_sequence")) {
                                        sequenceAllocationReached.countDown();
                                    }
                                    return invoke(connectionMethod, connection, connectionArguments);
                                });
                    }
                    return result;
                });
    }

    private Object invoke(java.lang.reflect.Method method, Object target, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }

    private MemoryRecord record(String id, Namespace namespace) {
        return new MemoryRecord(new MemoryId(id), namespace, MemoryType.SEMANTIC, MemoryScope.AGENT,
                MemoryRecord.LifecycleTier.LONG_TERM, MemoryStatus.ACTIVE,
                new MemoryContent("A durable fact", "text/plain"), 0.8, 0.6,
                Instant.parse("2026-09-03T08:15:30Z"), Instant.parse("2026-09-03T08:16:30Z"),
                Instant.parse("2026-09-03T08:00:00Z"), Instant.parse("2026-12-03T08:00:00Z"),
                Set.of(new MemoryId("source:z"), new MemoryId("source:a")),
                Set.of(new MemoryId("root:1")), 7);
    }

    private Namespace namespace(String tenantId) {
        return new Namespace(tenantId, "subject-1", "agent-1", "group-1", "session-1");
    }
}
