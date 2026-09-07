package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.spi.OutboxException;
import com.agentmemory.spi.ProcessedEventRepository;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

/**
 * Reusable processed-event contract. JDBC adapters supply a real transaction
 * and a persisted-row view so the contract verifies externally observable
 * ledger behavior rather than repository internals.
 */
abstract class OutboxContractTest {

    protected static final Instant STARTED_AT = Instant.parse("2026-09-03T12:00:00Z");
    protected static final Instant PROCESSED_AT = Instant.parse("2026-09-03T12:01:00Z");

    protected abstract ProcessedEventRepository processedEvents();

    protected abstract JdbcMemoryTransaction transaction();

    protected abstract ProcessedEventRow row(String consumerId, String eventId);

    @Test
    void beginAcquiresOnlyTheFirstDeliveryAndRetainsTheOriginalStartTime() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join()).isTrue();
            transaction.commit().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT.plusSeconds(30), transaction)
                    .toCompletableFuture().join()).isFalse();
            transaction.commit().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("IN_PROGRESS", null, STARTED_AT, null));
    }

    @Test
    void markProcessedRetainsMatchingEvidenceAndAcceptsAnEqualReplay() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join()).isTrue();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("PROCESSED", "result-hash-a", STARTED_AT, PROCESSED_AT));
    }

    @Test
    void beginReturnsFalseAfterTheSameDeliveryHasAlreadyBeenProcessed() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction).toCompletableFuture().join();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT.plusSeconds(30), transaction)
                    .toCompletableFuture().join()).isFalse();
            transaction.commit().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("PROCESSED", "result-hash-a", STARTED_AT, PROCESSED_AT));
    }

    @Test
    void markProcessedChangesOnlyTheMatchingConsumerAndEvent() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction).toCompletableFuture().join();
            processedEvents().begin("projection-a", "event-b", STARTED_AT.plusSeconds(1), transaction)
                    .toCompletableFuture().join();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("PROCESSED", "result-hash-a", STARTED_AT, PROCESSED_AT));
        assertThat(row("projection-a", "event-b"))
                .isEqualTo(new ProcessedEventRow("IN_PROGRESS", null, STARTED_AT.plusSeconds(1), null));
    }

    @Test
    void markProcessedRejectsMissingOrConflictingLedgerEvidence() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThatThrownBy(() -> processedEvents().markProcessed(
                    "projection-a", "missing-event", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(OutboxException.class)
                    .satisfies(failure -> assertThat(failure.getCause()).hasMessageContaining("missing"));
            transaction.rollback().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = transaction()) {
            processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThatThrownBy(() -> processedEvents().markProcessed(
                    "projection-a", "event-a", "result-hash-b", PROCESSED_AT.plusSeconds(1), transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(OutboxException.class)
                    .satisfies(failure -> assertThat(failure.getCause()).hasMessageContaining("conflicting"));
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("PROCESSED", "result-hash-a", STARTED_AT, PROCESSED_AT));
    }

    @Test
    void rollbackRemovesTheBeginAndProcessedSideEffects() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join()).isTrue();
            processedEvents().markProcessed("projection-a", "event-a", "result-hash-a", PROCESSED_AT, transaction)
                    .toCompletableFuture().join();
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a")).isNull();
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThat(processedEvents().begin("projection-a", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join()).isTrue();
            transaction.commit().toCompletableFuture().join();
        }
    }

    record ProcessedEventRow(String status, String resultHash, Instant startedAt, Instant processedAt) {
    }
}
