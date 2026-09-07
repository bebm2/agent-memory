package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryEvent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;
import com.agentmemory.spi.OutboxException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TransactionalOutboxTest {

    private static final Namespace NAMESPACE =
            new Namespace("tenant-a", "subject-a", "agent-a", "group-a", "session-a");
    private static final String NAMESPACE_KEY =
            "9:subject-a|7:agent-a|7:group-a|9:session-a";
    private static final String MEMORY_PAYLOAD =
            "9:memory-v1|3:m-1|8:tenant-a|9:subject-a|7:agent-a|7:group-a|9:session-a|"
                    + "8:SEMANTIC|5:AGENT|9:LONG_TERM|6:ACTIVE|12:durable fact|10:text/plain|4:0.75|3:0.5|"
                    + "30:2026-09-03T08:15:30.123456789Z|20:2026-09-03T08:16:31Z|-1:|"
                    + "20:2027-01-01T00:00:00Z|1:2|8:source-a|8:source-z|1:2|6:root-a|6:root-z|1:4";
    private static final String MEMORY_PAYLOAD_HASH =
            "782cc187c459da0a6895a46ba64d43a7c3d49000475bcc5400dca9339300e7a3";
    private static final String MEMORY_AGGREGATE_ID =
            "19:memory-aggregate-v1|8:tenant-a|9:subject-a|7:agent-a|7:group-a|9:session-a|3:m-1";
    private static final String MEMORY_EVENT_ID =
            "127c309028c0ea8f7abd3ac9775f05c12e518763947b513ec58bb4b7ba82e703";
    private static final String RELATIONS_PAYLOAD =
            "12:relations-v1|8:tenant-a|9:subject-a|7:agent-a|7:group-a|9:session-a|1:2|"
                    + "3:m-1|3:m-2|8:SUPPORTS|20:2026-09-03T09:00:10Z|10:evidence-a|"
                    + "3:m-2|3:m-1|7:UPDATES|24:2026-09-03T09:00:20.123Z|-1:";
    private static final String RELATIONS_PAYLOAD_HASH =
            "bac8007f63c8871149ffb307cb75f705f0bd94762efd5ada1aa9bd57d2ba2127";
    private static final String RELATIONS_AGGREGATE_ID =
            "17:relation-batch-v1|8:tenant-a|9:subject-a|7:agent-a|7:group-a|9:session-a|64:"
                    + RELATIONS_PAYLOAD_HASH;
    private static final String RELATIONS_EVENT_ID =
            "057f68d45204ccd9ac5a0db6b7c8cae103308d773b454b003869d18821a0d1ba";

    private DataSource dataSource;
    private JdbcMemoryStore store;

    @BeforeEach
    void setUp() {
        dataSource = H2DataSourceFactory.inMemory("transactional-outbox-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        store = new JdbcMemoryStore(dataSource, new H2Dialect());
    }

    @Test
    void newMemoryRecordCreatesOneCanonicalPendingEvent() throws SQLException {
        store.append(memory("m-1", orderedIds("source-z", "source-a"), orderedIds("root-z", "root-a")))
                .toCompletableFuture().join();

        OutboxRow event = oneEvent("MEMORY_APPENDED");
        assertThat(event.eventId()).isEqualTo(MEMORY_EVENT_ID);
        assertThat(event.tenantId()).isEqualTo("tenant-a");
        assertThat(event.namespaceKey()).isEqualTo(NAMESPACE_KEY);
        assertThat(event.aggregateId()).isEqualTo(MEMORY_AGGREGATE_ID);
        assertThat(event.aggregateVersion()).isEqualTo(4L);
        assertThat(event.payload()).isEqualTo(MEMORY_PAYLOAD);
        assertThat(event.payloadHash()).isEqualTo(MEMORY_PAYLOAD_HASH);
        assertThat(event.sourceWatermark()).isEqualTo(1L);
        assertThat(event.eventAt()).isEqualTo("2026-09-03T08:16:31Z");
        assertThat(event.status()).isEqualTo("PENDING");
        assertThat(event.attemptCount()).isZero();
        assertThat(event.availableAt()).isEqualTo(event.eventAt());
        assertThat(event.createdAt()).isEqualTo(event.eventAt());
        assertThat(event.updatedAt()).isEqualTo(event.eventAt());
    }

    @Test
    void equalMemoryReplayCreatesNoAdditionalEventOrWatermark() throws SQLException {
        MemoryRecord memory = memory("m-1", orderedIds("source-a", "source-z"), orderedIds("root-a", "root-z"));

        store.append(memory).toCompletableFuture().join();
        store.append(memory).toCompletableFuture().join();

        assertThat(count("outbox_event", null)).isEqualTo(1L);
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(1L);
    }

    @Test
    void equivalentEvidenceOrderProducesTheSameMemoryEvent() {
        MemoryEventCodec codec = new MemoryEventCodec();
        MemoryRecord first = memory("m-1", orderedIds("source-z", "source-a"), orderedIds("root-z", "root-a"));
        MemoryRecord reordered = memory("m-1", orderedIds("source-a", "source-z"), orderedIds("root-a", "root-z"));

        MemoryEvent firstEvent = codec.forMemoryAppend(first, 1L);
        MemoryEvent reorderedEvent = codec.forMemoryAppend(reordered, 1L);

        assertThat(reorderedEvent).isEqualTo(firstEvent);
        assertThat(firstEvent.payload()).isEqualTo(MEMORY_PAYLOAD);
        assertThat(firstEvent.payloadHash()).isEqualTo(MEMORY_PAYLOAD_HASH);
        assertThat(firstEvent.eventId()).isEqualTo(MEMORY_EVENT_ID);
    }

    @Test
    void canonicalizesNullOptionalNamespaceDimensionsForMemoryEvents() {
        Namespace namespace = new Namespace("tenant-a", "subject-a", null, null, null);
        MemoryRecord memory = memory("m-1", namespace, Set.of(), Set.of());

        MemoryEvent event = new MemoryEventCodec().forMemoryAppend(memory, 1L);

        assertThat(event.namespace()).isEqualTo(namespace);
        assertThat(event.payload()).contains("9:subject-a|-1:|-1:|-1:");
    }

    @Test
    void canonicalizesNullOptionalNamespaceDimensionsForRelationEvents() {
        Namespace namespace = new Namespace("tenant-a", "subject-a", null, null, null);
        MemoryRelation relation = new MemoryRelation(new MemoryId("m-1"), new MemoryId("m-2"),
                RelationType.SUPPORTS, Instant.parse("2026-09-03T09:00:10Z"), null);

        MemoryEvent event = new MemoryEventCodec().forRelationsAppend(namespace, List.of(relation), 3L);

        assertThat(event.namespace()).isEqualTo(namespace);
        assertThat(event.payload()).contains("9:subject-a|-1:|-1:|-1:");
    }

    @Test
    void newRelationBatchCreatesOneOrderIndependentCanonicalEventAndReplayCreatesNone() throws SQLException {
        store.append(memory("m-1", Set.of(), Set.of())).toCompletableFuture().join();
        store.append(memory("m-2", Set.of(), Set.of())).toCompletableFuture().join();
        MemoryRelation first = new MemoryRelation(new MemoryId("m-1"), new MemoryId("m-2"),
                RelationType.SUPPORTS, Instant.parse("2026-09-03T09:00:10Z"), new MemoryId("evidence-a"));
        MemoryRelation second = new MemoryRelation(new MemoryId("m-2"), new MemoryId("m-1"),
                RelationType.UPDATES, Instant.parse("2026-09-03T09:00:20.123Z"), null);

        store.appendRelations(NAMESPACE, List.of(second, first)).toCompletableFuture().join();
        store.appendRelations(NAMESPACE, List.of(first, second)).toCompletableFuture().join();

        OutboxRow event = oneEvent("RELATIONS_APPENDED");
        assertThat(event.eventId()).isEqualTo(RELATIONS_EVENT_ID);
        assertThat(event.aggregateId()).isEqualTo(RELATIONS_AGGREGATE_ID);
        assertThat(event.aggregateVersion()).isEqualTo(4L);
        assertThat(event.payload()).isEqualTo(RELATIONS_PAYLOAD);
        assertThat(event.payloadHash()).isEqualTo(RELATIONS_PAYLOAD_HASH);
        assertThat(event.sourceWatermark()).isEqualTo(4L);
        assertThat(event.eventAt()).isEqualTo("2026-09-03T09:00:20.123Z");
        assertThat(count("outbox_event", "RELATIONS_APPENDED")).isEqualTo(1L);
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(4L);

        MemoryEventCodec codec = new MemoryEventCodec();
        assertThat(codec.forRelationsAppend(NAMESPACE, List.of(first, second), 4L))
                .isEqualTo(codec.forRelationsAppend(NAMESPACE, List.of(second, first), 4L));
    }

    @Test
    void duplicateEventIdAppendIsIdempotent() throws SQLException {
        MemoryEvent event = new MemoryEventCodec().forMemoryAppend(
                memory("m-1", orderedIds("source-a", "source-z"), orderedIds("root-a", "root-z")), 1L);
        JdbcOutboxRepository outbox = new JdbcOutboxRepository(dataSource, new H2Dialect());

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThat(outbox.append(event, transaction).toCompletableFuture().join()).isEqualTo(event);
            assertThat(outbox.append(event, transaction).toCompletableFuture().join()).isEqualTo(event);
            transaction.commit().toCompletableFuture().join();
        }

        assertThat(count("outbox_event", null)).isEqualTo(1L);
    }

    @Test
    void outboxFailureRollsBackMemoryMutationAndWatermark() throws SQLException {
        addRejectingEventConstraint("MEMORY_APPENDED");

        assertThatThrownBy(() -> store.append(memory("m-1", Set.of(), Set.of())).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(OutboxException.class);

        assertThat(count("memory_record", null)).isZero();
        assertThat(count("outbox_event", null)).isZero();
        assertThat(count("memory_namespace_sequence", null)).isZero();
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isZero();
    }

    @Test
    void outboxFailureRollsBackRelationMutationAndWatermark() throws SQLException {
        store.append(memory("m-1", Set.of(), Set.of())).toCompletableFuture().join();
        store.append(memory("m-2", Set.of(), Set.of())).toCompletableFuture().join();
        addRejectingEventConstraint("RELATIONS_APPENDED");
        MemoryRelation relation = new MemoryRelation(new MemoryId("m-1"), new MemoryId("m-2"),
                RelationType.SUPPORTS, Instant.parse("2026-09-03T09:00:10Z"), null);

        assertThatThrownBy(() -> store.appendRelations(NAMESPACE, List.of(relation)).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(OutboxException.class);

        assertThat(count("memory_relation", null)).isZero();
        assertThat(count("outbox_event", "RELATIONS_APPENDED")).isZero();
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(2L);
    }

    private MemoryRecord memory(String id, Set<MemoryId> sourceEvidenceIds, Set<MemoryId> rootEvidenceIds) {
        return memory(id, NAMESPACE, sourceEvidenceIds, rootEvidenceIds);
    }

    private MemoryRecord memory(String id, Namespace namespace,
                                Set<MemoryId> sourceEvidenceIds, Set<MemoryId> rootEvidenceIds) {
        return new MemoryRecord(new MemoryId(id), namespace, MemoryType.SEMANTIC, MemoryScope.AGENT,
                MemoryRecord.LifecycleTier.LONG_TERM, MemoryStatus.ACTIVE,
                new MemoryContent("durable fact", "text/plain"), 0.75, 0.5,
                Instant.parse("2026-09-03T08:15:30.123456789Z"),
                Instant.parse("2026-09-03T08:16:31Z"), null,
                Instant.parse("2027-01-01T00:00:00Z"), sourceEvidenceIds, rootEvidenceIds, 4L);
    }

    private Set<MemoryId> orderedIds(String first, String second) {
        LinkedHashSet<MemoryId> ids = new LinkedHashSet<>();
        ids.add(new MemoryId(first));
        ids.add(new MemoryId(second));
        return ids;
    }

    private OutboxRow oneEvent(String eventType) throws SQLException {
        String sql = "SELECT event_id, tenant_id, namespace_key, aggregate_id, aggregate_version, payload, "
                + "payload_hash, source_watermark, event_at, status, attempt_count, available_at, created_at, updated_at "
                + "FROM outbox_event WHERE event_type = ?";
        try (Connection connection = dataSource.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, eventType);
            try (ResultSet result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                OutboxRow row = new OutboxRow(result.getString("event_id"), result.getString("tenant_id"),
                        result.getString("namespace_key"), result.getString("aggregate_id"),
                        result.getLong("aggregate_version"), result.getString("payload"),
                        result.getString("payload_hash"), result.getLong("source_watermark"),
                        result.getString("event_at"), result.getString("status"), result.getInt("attempt_count"),
                        result.getString("available_at"), result.getString("created_at"), result.getString("updated_at"));
                assertThat(result.next()).isFalse();
                return row;
            }
        }
    }

    private long count(String table, String eventType) throws SQLException {
        String sql = "SELECT COUNT(*) FROM " + table + (eventType == null ? "" : " WHERE event_type = ?");
        try (Connection connection = dataSource.getConnection(); var statement = connection.prepareStatement(sql)) {
            if (eventType != null) {
                statement.setString(1, eventType);
            }
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private void addRejectingEventConstraint(String eventType) throws SQLException {
        try (Connection connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE outbox_event ADD CONSTRAINT reject_" + eventType.toLowerCase()
                    + " CHECK (event_type <> '" + eventType + "')");
        }
    }

    private record OutboxRow(String eventId, String tenantId, String namespaceKey, String aggregateId,
                             long aggregateVersion, String payload, String payloadHash, long sourceWatermark,
                             String eventAt, String status, int attemptCount, String availableAt,
                             String createdAt, String updatedAt) {
    }
}
