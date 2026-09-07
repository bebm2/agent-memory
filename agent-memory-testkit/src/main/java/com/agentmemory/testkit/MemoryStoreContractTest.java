package com.agentmemory.testkit;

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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class MemoryStoreContractTest {
    private static final Namespace TENANT_A = new Namespace("tenant-a", "subject-a", "agent-a", null, null);
    private static final Namespace TENANT_B = new Namespace("tenant-b", "subject-b", "agent-b", null, null);
    private static final Namespace TENANT_A_OTHER_NAMESPACE = new Namespace(
            "tenant-a", "subject-other", "agent-other", "group-other", "session-other");

    @Test
    protected void appendsAndReadsOnlyFromTheRequestedNamespace() {
        MemoryStore store = createStore();
        MemoryRecord memory = record("memory-1", TENANT_A, "one");

        assertThat(store.append(memory).toCompletableFuture().join()).isEqualTo(memory);
        assertThat(store.get(memory.id(), TENANT_A).toCompletableFuture().join()).contains(memory);
        assertThat(store.get(memory.id(), TENANT_B).toCompletableFuture().join()).isEmpty();
    }

    @Test
    protected void queryNeverReturnsRecordsFromAnotherTenant() {
        MemoryStore store = createStore();
        store.append(record("memory-a", TENANT_A, "tenant a")).toCompletableFuture().join();
        store.append(record("memory-b", TENANT_B, "tenant b")).toCompletableFuture().join();

        MemoryPage page = store.query(new MemoryStoreQuery(TENANT_A, 10, null)).toCompletableFuture().join();

        assertThat(page.records()).extracting(MemoryRecord::id).containsExactly(new MemoryId("memory-a"));
    }

    @Test
    protected void queryUsesAppendOrderAndAnOpaqueCursor() {
        MemoryStore store = createStore();
        store.append(record("first", TENANT_A, "first")).toCompletableFuture().join();
        store.append(record("second", TENANT_A, "second")).toCompletableFuture().join();
        store.append(record("third", TENANT_A, "third")).toCompletableFuture().join();

        MemoryPage first = store.query(new MemoryStoreQuery(TENANT_A, 2, null)).toCompletableFuture().join();
        MemoryPage second = store.query(new MemoryStoreQuery(TENANT_A, 2, first.nextCursor())).toCompletableFuture().join();

        assertThat(first.records()).extracting(MemoryRecord::id)
                .containsExactly(new MemoryId("first"), new MemoryId("second"));
        assertThat(first.hasMore()).isTrue();
        assertThat(first.nextCursor()).isNotBlank();
        assertThat(second.records()).extracting(MemoryRecord::id).containsExactly(new MemoryId("third"));
        assertThat(second.hasMore()).isFalse();
        assertThat(second.nextCursor()).isNull();
    }

    @Test
    protected void rejectsACursorIssuedForAnotherNamespace() {
        MemoryStore store = createStore();
        store.append(record("first", TENANT_A, "first")).toCompletableFuture().join();
        store.append(record("second", TENANT_A, "second")).toCompletableFuture().join();
        String cursor = store.query(new MemoryStoreQuery(TENANT_A, 1, null))
                .toCompletableFuture().join().nextCursor();

        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(TENANT_A_OTHER_NAMESPACE, 1, cursor))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("invalid memory cursor");
    }

    @Test
    protected void rejectsMalformedCursors() {
        MemoryStore store = createStore();

        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(TENANT_A, 1, "not-a-memory-cursor"))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("invalid memory cursor");
    }

    @Test
    protected void appendingTheSameRecordIsIdempotent() {
        MemoryStore store = createStore();
        MemoryRecord memory = record("memory-1", TENANT_A, "same content");

        store.append(memory).toCompletableFuture().join();
        assertThat(store.append(memory).toCompletableFuture().join()).isEqualTo(memory);

        assertThat(store.query(new MemoryStoreQuery(TENANT_A, 10, null)).toCompletableFuture().join().records())
                .containsExactly(memory);
    }

    @Test
    protected void rejectsADuplicateIdWithDifferentContent() {
        MemoryStore store = createStore();
        store.append(record("memory-1", TENANT_A, "original")).toCompletableFuture().join();

        assertThatThrownBy(() -> store.append(record("memory-1", TENANT_A, "changed"))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(MemoryStore.DuplicateMemoryException.class);
    }

    @Test
    protected void rejectsDuplicateIdWhenAnyImmutableRecordMetadataDiffers() {
        MemoryStore store = createStore();
        MemoryRecord original = record("memory-1", TENANT_A, "same content");
        store.append(original).toCompletableFuture().join();

        List<MemoryRecord> conflictingReplays = List.of(
                new MemoryRecord(original.id(), original.namespace(), MemoryType.EPISODIC, original.scope(),
                        original.lifecycleTier(), original.status(), original.content(), original.confidence(),
                        original.importance(), original.occurredAt(), original.observedAt(), original.validFrom(),
                        original.validUntil(), original.sourceEvidenceIds(), original.rootEvidenceIds(), original.version()),
                new MemoryRecord(original.id(), original.namespace(), original.type(), MemoryScope.TENANT,
                        original.lifecycleTier(), original.status(), original.content(), original.confidence(),
                        original.importance(), original.occurredAt(), original.observedAt(), original.validFrom(),
                        original.validUntil(), original.sourceEvidenceIds(), original.rootEvidenceIds(), original.version()),
                new MemoryRecord(original.id(), original.namespace(), original.type(), original.scope(),
                        original.lifecycleTier(), original.status(), original.content(), original.confidence(),
                        original.importance(), original.occurredAt(), original.observedAt(), original.validFrom(),
                        original.validUntil(), Set.of(new MemoryId("new-evidence")), original.rootEvidenceIds(), original.version()),
                new MemoryRecord(original.id(), original.namespace(), original.type(), original.scope(),
                        original.lifecycleTier(), original.status(), original.content(), original.confidence(),
                        original.importance(), original.occurredAt(), original.observedAt(), original.validFrom(),
                        Instant.parse("2026-01-02T00:00:00Z"), original.sourceEvidenceIds(), original.rootEvidenceIds(),
                        original.version()),
                new MemoryRecord(original.id(), original.namespace(), original.type(), original.scope(),
                        original.lifecycleTier(), original.status(), original.content(), original.confidence(),
                        original.importance(), original.occurredAt(), original.observedAt(), original.validFrom(),
                        original.validUntil(), original.sourceEvidenceIds(), original.rootEvidenceIds(), original.version() + 1));

        for (MemoryRecord conflictingReplay : conflictingReplays) {
            assertThatThrownBy(() -> store.append(conflictingReplay).toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(MemoryStore.DuplicateMemoryException.class);
        }
    }

    @Test
    protected void appendingTheSameRelationTwiceIsIdempotentAndTenantScoped() {
        MemoryStore store = createStore();
        MemoryRecord first = record("first", TENANT_A, "first");
        MemoryRecord second = record("second", TENANT_A, "second");
        MemoryRelation relation = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00Z"), null);
        store.append(first).toCompletableFuture().join();
        store.append(second).toCompletableFuture().join();

        store.appendRelations(TENANT_A, List.of(relation)).toCompletableFuture().join();
        store.appendRelations(TENANT_A, List.of(relation)).toCompletableFuture().join();

        List<MemoryRelation> relations = store.relations(TENANT_A).toCompletableFuture().join();
        assertThat(relations).containsExactly(relation);
        assertThatThrownBy(() -> relations.add(relation)).isInstanceOf(UnsupportedOperationException.class);
        assertThat(store.relations(TENANT_B).toCompletableFuture().join()).isEmpty();
    }

    @Test
    protected void retainsRelationsThatDifferOnlyByCreationTime() {
        MemoryStore store = createStore();
        MemoryRecord first = record("first", TENANT_A, "first");
        MemoryRecord second = record("second", TENANT_A, "second");
        MemoryRelation earlier = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00.123456789Z"), null);
        MemoryRelation later = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00.123456790Z"), null);
        store.append(first).toCompletableFuture().join();
        store.append(second).toCompletableFuture().join();

        store.appendRelations(TENANT_A, List.of(earlier, later)).toCompletableFuture().join();

        assertThat(store.relations(TENANT_A).toCompletableFuture().join()).containsExactly(earlier, later);
    }

    @Test
    protected void permitsTheSameMemoryIdInDifferentTenantsWithoutLeakingContent() {
        MemoryStore store = createStore();
        MemoryId sharedId = new MemoryId("shared-id");
        MemoryRecord inTenantA = record(sharedId.value(), TENANT_A, "tenant a content");
        MemoryRecord inTenantB = record(sharedId.value(), TENANT_B, "tenant b content");

        assertThat(store.append(inTenantA).toCompletableFuture().join()).isEqualTo(inTenantA);
        assertThat(store.append(inTenantB).toCompletableFuture().join()).isEqualTo(inTenantB);
        assertThat(store.get(sharedId, TENANT_A).toCompletableFuture().join()).contains(inTenantA);
        assertThat(store.get(sharedId, TENANT_B).toCompletableFuture().join()).contains(inTenantB);
    }

    @Test
    protected void permitsTheSameMemoryIdInDifferentNamespacesOfOneTenant() {
        MemoryStore store = createStore();
        MemoryId sharedId = new MemoryId("shared-namespace-id");
        MemoryRecord first = record(sharedId.value(), TENANT_A, "first namespace");
        MemoryRecord second = record(sharedId.value(), TENANT_A_OTHER_NAMESPACE, "second namespace");

        assertThat(store.append(first).toCompletableFuture().join()).isEqualTo(first);
        assertThat(store.append(second).toCompletableFuture().join()).isEqualTo(second);
        assertThat(store.get(sharedId, TENANT_A).toCompletableFuture().join()).contains(first);
        assertThat(store.get(sharedId, TENANT_A_OTHER_NAMESPACE).toCompletableFuture().join()).contains(second);
    }

    @Test
    protected void advancesTheNamespaceWatermarkForNewRecordsAndRelationsOnly() {
        MemoryStore store = createStore();
        MemoryRecord first = record("watermark-first", TENANT_A, "first");
        MemoryRecord second = record("watermark-second", TENANT_A, "second");
        MemoryRelation relation = new MemoryRelation(first.id(), second.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00Z"), null);

        assertThat(store.watermark(TENANT_A).toCompletableFuture().join()).isZero();
        store.append(first).toCompletableFuture().join();
        store.append(first).toCompletableFuture().join();
        store.append(second).toCompletableFuture().join();
        store.appendRelations(TENANT_A, List.of(relation)).toCompletableFuture().join();
        store.appendRelations(TENANT_A, List.of(relation)).toCompletableFuture().join();

        assertThat(store.watermark(TENANT_A).toCompletableFuture().join()).isEqualTo(3L);
    }

    @Test
    protected void relatesIdenticalEndpointIdsIndependentlyWithinEachTenant() {
        MemoryStore store = createStore();
        MemoryRecord firstInTenantA = record("first", TENANT_A, "tenant a first");
        MemoryRecord secondInTenantA = record("second", TENANT_A, "tenant a second");
        MemoryRecord firstInTenantB = record("first", TENANT_B, "tenant b first");
        MemoryRecord secondInTenantB = record("second", TENANT_B, "tenant b second");
        MemoryRelation relation = new MemoryRelation(new MemoryId("second"), new MemoryId("first"),
                RelationType.SUPERSEDES, Instant.parse("2026-01-01T00:00:00Z"), null);
        store.append(firstInTenantA).toCompletableFuture().join();
        store.append(secondInTenantA).toCompletableFuture().join();
        store.append(firstInTenantB).toCompletableFuture().join();
        store.append(secondInTenantB).toCompletableFuture().join();

        store.appendRelations(TENANT_A, List.of(relation)).toCompletableFuture().join();
        store.appendRelations(TENANT_B, List.of(relation)).toCompletableFuture().join();

        assertThat(store.relations(TENANT_A).toCompletableFuture().join()).containsExactly(relation);
        assertThat(store.relations(TENANT_B).toCompletableFuture().join()).containsExactly(relation);
    }

    @Test
    protected void rejectsRelationsWhoseEndpointsAreInDifferentNamespaces() {
        MemoryStore store = createStore();
        MemoryRecord inTenantA = record("tenant-a-memory", TENANT_A, "tenant a");
        MemoryRecord inTenantB = record("tenant-b-memory", TENANT_B, "tenant b");
        store.append(inTenantA).toCompletableFuture().join();
        store.append(inTenantB).toCompletableFuture().join();

        MemoryRelation crossNamespace = new MemoryRelation(inTenantA.id(), inTenantB.id(), RelationType.SUPPORTS,
                Instant.parse("2026-01-01T00:00:00Z"), null);

        assertThatThrownBy(() -> store.appendRelations(TENANT_A, List.of(crossNamespace)).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(MemoryStore.InvalidRelationException.class);
    }

    protected abstract MemoryStore createStore();

    private static MemoryRecord record(String id, Namespace namespace, String content) {
        Instant timestamp = Instant.parse("2026-01-01T00:00:00Z");
        return new MemoryRecord(new MemoryId(id), namespace, MemoryType.SEMANTIC, MemoryScope.USER,
                MemoryRecord.LifecycleTier.LONG_TERM, MemoryStatus.ACTIVE,
                new MemoryContent(content, "text/plain"), 1.0, 1.0, timestamp, timestamp,
                null, null, Set.of(), Set.of(), 0);
    }
}


