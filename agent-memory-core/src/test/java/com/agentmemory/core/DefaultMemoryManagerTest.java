package com.agentmemory.core;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryInput;
import com.agentmemory.api.MemoryQuery;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RecallResult;
import com.agentmemory.api.RelationType;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultMemoryManagerTest {
    private static final Namespace SESSION_A = new Namespace("tenant-a", "subject-a", "agent-a", "group-a", "session-a");
    private static final Namespace SESSION_B = new Namespace("tenant-b", "subject-b", "agent-b", "group-b", "session-b");
    private static final Instant NOW = Instant.parse("2026-09-02T12:00:00Z");

    @Test
    void remembersAndRecallsAnExplicitRecordWithCompleteEvidenceAndWatermark() {
        DefaultMemoryManager manager = manager(new TestMemoryStore());

        MemoryRecord stored = manager.remember(SESSION_A, input("one", MemoryScope.SESSION, 7L,
                Set.of(new MemoryId("source-one")), Set.of(new MemoryId("root-one"))))
                .toCompletableFuture().join();
        RecallResult recalled = manager.recall(SESSION_A, MemoryQuery.all(SESSION_A))
                .toCompletableFuture().join();

        assertThat(stored.observedAt()).isEqualTo(NOW);
        assertThat(recalled.records()).containsExactly(stored);
        assertThat(recalled.status()).isEqualTo(RecallResult.Status.COMPLETE);
        assertThat(recalled.watermark()).isEqualTo(1L);
        assertThat(recalled.evidenceIds()).containsExactlyInAnyOrder(new MemoryId("source-one"), new MemoryId("root-one"));
    }

    @Test
    void deniesCrossTenantRecallBeforeTheStoreIsRead() {
        TestMemoryStore store = new TestMemoryStore();
        DefaultMemoryManager manager = manager(store);
        Namespace foreignActor = new Namespace("tenant-b", "subject-a", "agent-a", "group-a", "session-a");

        assertThatThrownBy(() -> manager.recall(foreignActor, MemoryQuery.all(SESSION_A))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(SecurityException.class);
        assertThat(store.queryCalls).isZero();
        assertThat(store.relationCalls).isZero();
    }

    @Test
    void filtersRecallByRequestedScopes() {
        TestMemoryStore store = new TestMemoryStore();
        MemoryRecord session = record("session", MemoryScope.SESSION, 1L);
        MemoryRecord agent = record("agent", MemoryScope.AGENT, 2L);
        store.append(session).toCompletableFuture().join();
        store.append(agent).toCompletableFuture().join();
        DefaultMemoryManager manager = manager(store);

        RecallResult recalled = manager.recall(SESSION_A,
                new MemoryQuery(SESSION_A, Set.of(MemoryScope.SESSION), 10))
                .toCompletableFuture().join();

        assertThat(recalled.records()).containsExactly(session);
    }

    @Test
    void projectsSupersededRecordsOutOfRecall() {
        DefaultMemoryManager manager = manager(new TestMemoryStore());
        MemoryRecord oldRecord = manager.remember(SESSION_A, input("old", MemoryScope.SESSION, 1L, Set.of(), Set.of()))
                .toCompletableFuture().join();
        MemoryRecord replacement = manager.remember(SESSION_A, input("replacement", MemoryScope.SESSION, 2L, Set.of(), Set.of()))
                .toCompletableFuture().join();

        manager.relate(SESSION_A, new MemoryRelation(replacement.id(), oldRecord.id(), RelationType.SUPERSEDES, NOW, null))
                .toCompletableFuture().join();

        assertThat(manager.recall(SESSION_A, MemoryQuery.all(SESSION_A)).toCompletableFuture().join().records())
                .containsExactly(replacement);
    }

    @Test
    void relatesIdenticalEndpointIdsWithinEachCallersNamespace() {
        TestMemoryStore store = new TestMemoryStore();
        DefaultMemoryManager manager = manager(store);
        MemoryRecord oldInTenantA = record("old", SESSION_A, MemoryScope.SESSION, 1L);
        MemoryRecord replacementInTenantA = record("replacement", SESSION_A, MemoryScope.SESSION, 2L);
        MemoryRecord oldInTenantB = record("old", SESSION_B, MemoryScope.SESSION, 1L);
        MemoryRecord replacementInTenantB = record("replacement", SESSION_B, MemoryScope.SESSION, 2L);
        store.append(oldInTenantA).toCompletableFuture().join();
        store.append(replacementInTenantA).toCompletableFuture().join();
        store.append(oldInTenantB).toCompletableFuture().join();
        store.append(replacementInTenantB).toCompletableFuture().join();
        MemoryRelation relation = new MemoryRelation(replacementInTenantA.id(), oldInTenantA.id(),
                RelationType.SUPERSEDES, NOW, null);

        manager.relate(SESSION_A, relation).toCompletableFuture().join();
        manager.relate(SESSION_B, relation).toCompletableFuture().join();

        assertThat(manager.recall(SESSION_A, MemoryQuery.all(SESSION_A)).toCompletableFuture().join().records())
                .containsExactly(replacementInTenantA);
        assertThat(manager.recall(SESSION_B, MemoryQuery.all(SESSION_B)).toCompletableFuture().join().records())
                .containsExactly(replacementInTenantB);
    }

    @Test
    void retriesWhenAConcurrentRecordAndRelationAppendInterleavePagedRecall() {
        MemoryRecord oldRecord = record("old", MemoryScope.SESSION, 41L);
        MemoryRecord replacement = record("replacement", MemoryScope.SESSION, 99L);
        MemoryRelation supersedes = new MemoryRelation(replacement.id(), oldRecord.id(), RelationType.SUPERSEDES, NOW, null);
        InterleavingStore store = new InterleavingStore(replacement, supersedes);
        store.append(oldRecord).toCompletableFuture().join();
        store.startWriter();
        DefaultMemoryManager manager = manager(store);

        try {
            RecallResult recalled = manager.recall(SESSION_A, MemoryQuery.all(SESSION_A))
                    .toCompletableFuture().join();

            assertThat(recalled.status()).isEqualTo(RecallResult.Status.COMPLETE);
            assertThat(recalled.records()).containsExactly(replacement);
            assertThat(recalled.watermark()).isEqualTo(3L);
            assertThat(store.queryCalls).isEqualTo(3);
        } finally {
            store.close();
        }
    }

    @Test
    void failsInsteadOfReportingCompleteWhenStoreProgressNeverStabilizes() {
        NeverStableStore store = new NeverStableStore();
        store.append(record("initial", MemoryScope.SESSION, 1L)).toCompletableFuture().join();
        DefaultMemoryManager manager = manager(store);

        assertThatThrownBy(() -> manager.recall(SESSION_A, MemoryQuery.all(SESSION_A)).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(DefaultMemoryManager.IncompleteRecallException.class);
    }

    @Test
    void snapshotsInputAndRecallCollectionsAgainstMutation() {
        Set<MemoryId> sourceEvidence = new java.util.LinkedHashSet<>(Set.of(new MemoryId("source-one")));
        DefaultMemoryManager manager = manager(new TestMemoryStore());

        MemoryRecord stored = manager.remember(SESSION_A, input("one", MemoryScope.SESSION, 1L, sourceEvidence, Set.of()))
                .toCompletableFuture().join();
        sourceEvidence.add(new MemoryId("later"));
        RecallResult recalled = manager.recall(SESSION_A, MemoryQuery.all(SESSION_A)).toCompletableFuture().join();

        assertThat(stored.sourceEvidenceIds()).containsExactly(new MemoryId("source-one"));
        assertThatThrownBy(() -> stored.sourceEvidenceIds().add(new MemoryId("forbidden")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> recalled.records().add(stored))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> recalled.evidenceIds().add(new MemoryId("forbidden")))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static DefaultMemoryManager manager(TestMemoryStore store) {
        return new DefaultMemoryManager(store, new DefaultMemoryAccessPolicy(), new MemoryViewProjector(),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static MemoryInput input(String id, MemoryScope scope, long version,
                                     Set<MemoryId> sourceEvidenceIds, Set<MemoryId> rootEvidenceIds) {
        return new MemoryInput(new MemoryId(id), MemoryType.SEMANTIC, scope,
                MemoryRecord.LifecycleTier.SHORT_TERM, new MemoryContent("content for " + id, "text/plain"),
                0.8, 0.6, NOW, null, null, sourceEvidenceIds, rootEvidenceIds, version);
    }

    private static MemoryRecord record(String id, MemoryScope scope, long version) {
        return record(id, SESSION_A, scope, version);
    }

    private static MemoryRecord record(String id, Namespace namespace, MemoryScope scope, long version) {
        return new MemoryRecord(new MemoryId(id), namespace, MemoryType.SEMANTIC, scope,
                MemoryRecord.LifecycleTier.SHORT_TERM, MemoryStatus.ACTIVE,
                new MemoryContent("content for " + id, "text/plain"), 0.8, 0.6,
                NOW, NOW, null, null, Set.of(), Set.of(), version);
    }

    private static class TestMemoryStore implements MemoryStore {
        private final Map<Namespace, Map<MemoryId, MemoryRecord>> records = new LinkedHashMap<>();
        private final Map<Namespace, List<MemoryRelation>> relations = new LinkedHashMap<>();
        private long watermark;
        protected int queryCalls;
        private int relationCalls;

        @Override
        public synchronized CompletionStage<MemoryRecord> append(MemoryRecord memory) {
            records.computeIfAbsent(memory.namespace(), ignored -> new LinkedHashMap<>()).putIfAbsent(memory.id(), memory);
            watermark++;
            return CompletableFuture.completedFuture(records.get(memory.namespace()).get(memory.id()));
        }

        @Override
        public synchronized CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace) {
            return CompletableFuture.completedFuture(Optional.ofNullable(records.getOrDefault(namespace, Map.of()).get(id)));
        }

        @Override
        public synchronized CompletionStage<MemoryPage> query(MemoryStoreQuery query) {
            queryCalls++;
            List<MemoryRecord> all = new ArrayList<>(records.getOrDefault(query.namespace(), Map.of()).values());
            int start = query.cursor() == null ? 0 : Integer.parseInt(query.cursor());
            int end = Math.min(start + 1, all.size());
            boolean hasMore = end < all.size();
            return CompletableFuture.completedFuture(new MemoryPage(all.subList(start, end), hasMore ? String.valueOf(end) : null, hasMore));
        }

        @Override
        public synchronized CompletionStage<Void> appendRelations(Namespace namespace, List<MemoryRelation> newRelations) {
            for (MemoryRelation relation : newRelations) {
                relations.computeIfAbsent(namespace, ignored -> new ArrayList<>()).add(relation);
                watermark++;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public synchronized CompletionStage<List<MemoryRelation>> relations(Namespace namespace) {
            relationCalls++;
            return CompletableFuture.completedFuture(List.copyOf(relations.getOrDefault(namespace, List.of())));
        }

        public synchronized CompletionStage<Long> watermark(Namespace namespace) {
            return CompletableFuture.completedFuture(watermark);
        }
    }

    private static final class InterleavingStore extends TestMemoryStore implements AutoCloseable {
        private final MemoryRecord replacement;
        private final MemoryRelation supersedes;
        private final CountDownLatch firstPageRead = new CountDownLatch(1);
        private final CountDownLatch writerFinished = new CountDownLatch(1);
        private final ExecutorService writer = Executors.newSingleThreadExecutor();

        private InterleavingStore(MemoryRecord replacement, MemoryRelation supersedes) {
            this.replacement = replacement;
            this.supersedes = supersedes;
        }

        private void startWriter() {
            writer.submit(() -> {
                await(firstPageRead);
                append(replacement).toCompletableFuture().join();
                appendRelations(SESSION_A, List.of(supersedes)).toCompletableFuture().join();
                writerFinished.countDown();
            });
        }

        @Override
        public CompletionStage<MemoryPage> query(MemoryStoreQuery query) {
            CompletionStage<MemoryPage> page = super.query(query);
            if (query.cursor() == null) {
                firstPageRead.countDown();
            }
            return page;
        }

        @Override
        public CompletionStage<List<MemoryRelation>> relations(Namespace namespace) {
            await(writerFinished);
            return super.relations(namespace);
        }

        @Override
        public void close() {
            writer.shutdownNow();
        }

        private static void await(CountDownLatch latch) {
            try {
                if (!latch.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting for interleaving");
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError(exception);
            }
        }
    }

    private static final class NeverStableStore extends TestMemoryStore {
        private int changeCount;

        @Override
        public CompletionStage<MemoryPage> query(MemoryStoreQuery query) {
            CompletionStage<MemoryPage> page = super.query(query);
            if (query.cursor() == null) {
                changeCount++;
                append(record("change-" + changeCount, MemoryScope.SESSION, changeCount + 1L))
                        .toCompletableFuture().join();
            }
            return page;
        }
    }
}
