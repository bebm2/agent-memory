package com.agentmemory.store.memory;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStoreQuery;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.Set;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryMemoryStoreTest {
    private static final Namespace NAMESPACE = new Namespace("tenant-a", "subject-a", "agent-a", null, null);

    @Test
    void queryReturnsAnImmutableSnapshot() {
        InMemoryMemoryStore store = new InMemoryMemoryStore();
        store.append(record("one")).toCompletableFuture().join();

        MemoryPage page = store.query(new MemoryStoreQuery(NAMESPACE, 1, null)).toCompletableFuture().join();

        assertThatThrownBy(() -> page.records().add(record("two")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(store.query(new MemoryStoreQuery(NAMESPACE, 10, null)).toCompletableFuture().join().records())
                .containsExactly(record("one"));
    }

    @Test
    void rejectsCursorsThatDoNotBelongToTheRequestedNamespace() {
        InMemoryMemoryStore store = new InMemoryMemoryStore();
        Namespace other = new Namespace("tenant-a", "subject-b", "agent-b", null, null);
        store.append(record("one")).toCompletableFuture().join();
        store.append(record("two")).toCompletableFuture().join();
        String cursor = store.query(new MemoryStoreQuery(NAMESPACE, 1, null)).toCompletableFuture().join().nextCursor();

        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(other, 1, cursor)).toCompletableFuture().join())
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedForgedAndOutOfRangeCursors() {
        InMemoryMemoryStore store = new InMemoryMemoryStore();
        store.append(record("one")).toCompletableFuture().join();
        store.append(record("two")).toCompletableFuture().join();

        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(NAMESPACE, 1, "not-a-cursor"))
                .toCompletableFuture().join()).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(NAMESPACE, 1, forgedCursor(NAMESPACE, 1)))
                .toCompletableFuture().join()).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.query(new MemoryStoreQuery(NAMESPACE, 1, forgedCursor(NAMESPACE, 999)))
                .toCompletableFuture().join()).hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void serializesConcurrentAppendsAndQueriesSoACursorCannotSkipAnEarlierReservation() throws Exception {
        CountDownLatch firstReservation = new CountDownLatch(1);
        CountDownLatch allowFirstPublication = new CountDownLatch(1);
        InMemoryMemoryStore store = new InMemoryMemoryStore(record -> {
            if (record.id().equals(new MemoryId("first"))) {
                firstReservation.countDown();
                await(allowFirstPublication);
            }
        });

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            Future<?> first = executor.submit(() -> store.append(record("first")).toCompletableFuture().join());
            assertThat(firstReservation.await(5, TimeUnit.SECONDS)).isTrue();
            Future<?> second = executor.submit(() -> store.append(record("second")).toCompletableFuture().join());
            Future<?> third = executor.submit(() -> store.append(record("third")).toCompletableFuture().join());
            Future<MemoryPage> page = executor.submit(() -> store.query(new MemoryStoreQuery(NAMESPACE, 1, null))
                    .toCompletableFuture().join());

            assertThat(second.isDone()).isFalse();
            assertThat(third.isDone()).isFalse();
            assertThat(page.isDone()).isFalse();

            allowFirstPublication.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            third.get(5, TimeUnit.SECONDS);

            page.get(5, TimeUnit.SECONDS);
            MemoryPage firstPage = store.query(new MemoryStoreQuery(NAMESPACE, 1, null))
                    .toCompletableFuture().join();
            MemoryPage nextPage = store.query(new MemoryStoreQuery(NAMESPACE, 10, firstPage.nextCursor()))
                    .toCompletableFuture().join();
            assertThat(firstPage.records()).extracting(MemoryRecord::id).containsExactly(new MemoryId("first"));
            assertThat(nextPage.records()).extracting(MemoryRecord::id)
                    .containsExactlyInAnyOrder(new MemoryId("second"), new MemoryId("third"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void keepsTheRelationStoreInternalToTheAdapterPackage() {
        assertThat(java.lang.reflect.Modifier.isPublic(InMemoryRelationStore.class.getModifiers())).isFalse();
    }

    @Test
    void advancesTheNamespaceWatermarkOnlyForNewRecordsAndRelations() {
        InMemoryMemoryStore store = new InMemoryMemoryStore();
        MemoryRecord first = record("first");
        MemoryRecord second = record("second");

        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isZero();
        store.append(first).toCompletableFuture().join();
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(1L);
        store.append(first).toCompletableFuture().join();
        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(1L);
        store.append(second).toCompletableFuture().join();
        store.appendRelations(NAMESPACE, List.of(new MemoryRelation(second.id(), first.id(), RelationType.SUPERSEDES,
                Instant.parse("2026-01-02T00:00:00Z"), null))).toCompletableFuture().join();

        assertThat(store.watermark(NAMESPACE).toCompletableFuture().join()).isEqualTo(3L);
    }

    private static String forgedCursor(Namespace namespace, long sequence) {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeUTF(namespace.tenantId());
            output.writeUTF(namespace.subjectId());
            writeOptional(output, namespace.agentId());
            writeOptional(output, namespace.agentGroupId());
            writeOptional(output, namespace.sessionId());
            output.writeLong(sequence);
            output.flush();
            return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.toByteArray());
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }

    private static void writeOptional(DataOutputStream output, String value) throws Exception {
        output.writeBoolean(value != null);
        if (value != null) {
            output.writeUTF(value);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for test synchronization");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }

    private static MemoryRecord record(String id) {
        Instant timestamp = Instant.parse("2026-01-01T00:00:00Z");
        return new MemoryRecord(new MemoryId(id), NAMESPACE, MemoryType.SEMANTIC, MemoryScope.USER,
                MemoryRecord.LifecycleTier.LONG_TERM, MemoryStatus.ACTIVE,
                new MemoryContent(id, "text/plain"), 1.0, 1.0, timestamp, timestamp,
                null, null, Set.of(), Set.of(), 0);
    }
}
