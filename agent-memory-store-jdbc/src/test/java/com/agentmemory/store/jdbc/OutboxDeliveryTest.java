package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.api.MemoryEvent;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.OutboxMessage;
import com.agentmemory.api.OutboxStatus;
import com.agentmemory.spi.EventPublisher;
import com.agentmemory.spi.OutboxException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OutboxDeliveryTest {

    private static final Instant NOW = Instant.parse("2026-09-03T12:00:00Z");
    private static final Duration LEASE = Duration.ofMinutes(1);
    private static final Namespace NAMESPACE = new Namespace("tenant-a", "subject-a", "agent-a", null, null);

    private DataSource dataSource;
    private JdbcOutboxRepository outbox;

    @BeforeEach
    void setUp() {
        dataSource = H2DataSourceFactory.inMemory("outbox-delivery-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        outbox = new JdbcOutboxRepository(dataSource, new H2Dialect());
    }

    @Test
    void claimsPendingAndExpiredRowsInEventIdOrderAndIncrementsAttempts() throws Exception {
        append(event("event-b"));
        append(event("event-a"));
        claim("old-worker", ClaimToken.create("old-worker"), 1, NOW.minusSeconds(20), NOW.minusSeconds(10));

        String claimToken = ClaimToken.create("worker-a");
        List<OutboxMessage> claimed = claim("worker-a", claimToken, 10, NOW, NOW.plus(LEASE));

        assertThat(claimed).extracting(message -> message.event().eventId()).containsExactly("event-a", "event-b");
        assertThat(claimed).allSatisfy(message -> {
            assertThat(message.status()).isEqualTo(OutboxStatus.CLAIMED);
            assertThat(message.claimToken()).isEqualTo(claimToken);
            assertThat(message.claimedUntil()).isEqualTo(NOW.plus(LEASE));
        });
        assertThat(claimed).extracting(OutboxMessage::attempts).containsExactly(2, 1);
        assertThat(row("event-a").workerId()).isEqualTo("worker-a");
    }

    @Test
    void serviceCreatesUniqueWorkerBoundClaimTokens() {
        append(event("event-a"));
        append(event("event-b"));
        OutboxDeliveryService service = service(confirmedPublisher(), new RetryPolicy(3, Duration.ofSeconds(5), Duration.ofMinutes(1)));

        OutboxMessage first = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);
        OutboxMessage second = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        assertThat(ClaimToken.workerId(first.claimToken())).isEqualTo("worker-a");
        assertThat(first.claimToken()).isNotEqualTo(second.claimToken());
        assertThat(ClaimToken.workerId(second.claimToken())).isEqualTo("worker-a");
    }

    @Test
    void rejectsAcknowledgementWithAStaleClaimToken() {
        append(event("event-a"));
        String claimToken = ClaimToken.create("worker-a");
        claim("worker-a", claimToken, 1, NOW, NOW.plus(LEASE));

        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            assertThatThrownBy(() -> outbox.markPublished("event-a", ClaimToken.create("worker-a"), NOW, transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(OutboxException.class);
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("event-a").status()).isEqualTo(OutboxStatus.CLAIMED.name());
    }

    @Test
    void confirmedPublicationMarksTheCurrentClaimPublishedAfterPublishReturns() {
        append(event("event-a"));
        OutboxDeliveryService service = service(confirmedPublisher(), new RetryPolicy(3, Duration.ofSeconds(5), Duration.ofMinutes(1)));
        OutboxMessage message = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        service.deliver(message).toCompletableFuture().join();

        OutboxRow stored = row("event-a");
        assertThat(stored.status()).isEqualTo(OutboxStatus.PUBLISHED.name());
        assertThat(stored.publishedAt()).isEqualTo(NOW.toString());
        assertThat(stored.claimToken()).isNull();
        assertThat(stored.workerId()).isNull();
        assertThat(stored.leaseExpiresAt()).isNull();
    }

    @Test
    void deliveryPublishesOnlyAfterTheClaimTransactionCommits() {
        append(event("event-a"));
        AtomicReference<String> visibleStatus = new AtomicReference<>();
        EventPublisher publisher = message -> {
            visibleStatus.set(row(message.event().eventId()).status());
            return CompletableFuture.completedFuture(
                    new EventPublisher.PublicationResult(EventPublisher.PublicationResult.Outcome.CONFIRMED));
        };
        OutboxDeliveryService service = service(publisher, new RetryPolicy(3, Duration.ofSeconds(5), Duration.ofMinutes(1)));
        OutboxMessage message = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        service.deliver(message).toCompletableFuture().join();

        assertThat(visibleStatus).hasValue(OutboxStatus.CLAIMED.name());
    }

    @Test
    void knownPublicationFailureSchedulesBoundedRetry() {
        append(event("event-a"));
        RetryPolicy retryPolicy = new RetryPolicy(3, Duration.ofSeconds(5), Duration.ofMinutes(1));
        OutboxDeliveryService service = service(message -> CompletableFuture.failedFuture(new IllegalStateException("broker down")), retryPolicy);
        OutboxMessage message = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        service.deliver(message).toCompletableFuture().join();

        OutboxRow stored = row("event-a");
        assertThat(stored.status()).isEqualTo(OutboxStatus.PENDING.name());
        assertThat(stored.attempts()).isEqualTo(1);
        assertThat(stored.availableAt()).isEqualTo(NOW.plusSeconds(5).toString());
        assertThat(stored.claimToken()).isNull();
    }

    @Test
    void knownPublicationFailureDeadLettersAtMaximumAttemptCount() {
        append(event("event-a"));
        OutboxDeliveryService service = service(message -> CompletableFuture.failedFuture(new IllegalStateException("broker down")),
                new RetryPolicy(2, Duration.ofSeconds(5), Duration.ofMinutes(1)));

        OutboxMessage first = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);
        service.deliver(first).toCompletableFuture().join();
        OutboxMessage second = service.claim("worker-a", 1, NOW.plusSeconds(5)).toCompletableFuture().join().get(0);
        service.deliver(second).toCompletableFuture().join();

        OutboxRow stored = row("event-a");
        assertThat(stored.status()).isEqualTo(OutboxStatus.DEAD_LETTER.name());
        assertThat(stored.attempts()).isEqualTo(2);
        assertThat(stored.claimToken()).isNull();
    }

    @Test
    void synchronousPublisherFailureUsesRetryAndDeadLetterProtocol() {
        append(event("event-a"));
        OutboxDeliveryService service = service(message -> { throw new IllegalStateException("broker down"); },
                new RetryPolicy(1, Duration.ofSeconds(5), Duration.ofMinutes(1)));
        OutboxMessage message = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        service.deliver(message).toCompletableFuture().join();
        assertThat(row("event-a").status()).isEqualTo(OutboxStatus.DEAD_LETTER.name());
    }

    @Test
    void unknownPublicationOutcomeLeavesClaimForLeaseExpiryRecovery() {
        append(event("event-a"));
        OutboxDeliveryService service = service(message -> CompletableFuture.completedFuture(
                new EventPublisher.PublicationResult(EventPublisher.PublicationResult.Outcome.UNKNOWN)),
                new RetryPolicy(3, Duration.ofSeconds(5), Duration.ofMinutes(1)));
        OutboxMessage first = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        assertThatThrownBy(() -> service.deliver(first).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(OutboxException.class);
        assertThat(row("event-a").status()).isEqualTo(OutboxStatus.CLAIMED.name());

        OutboxMessage recovered = service.claim("worker-b", 1, NOW.plus(LEASE)).toCompletableFuture().join().get(0);
        assertThat(recovered.event().eventId()).isEqualTo("event-a");
        assertThat(recovered.attempts()).isEqualTo(2);
        assertThat(ClaimToken.workerId(recovered.claimToken())).isEqualTo("worker-b");
    }

    @Test
    void unknownPublicationOutcomeDeadLettersAtAttemptLimit() {
        append(event("event-a"));
        OutboxDeliveryService service = service(message -> CompletableFuture.completedFuture(
                        new EventPublisher.PublicationResult(EventPublisher.PublicationResult.Outcome.UNKNOWN)),
                new RetryPolicy(1, Duration.ofSeconds(5), Duration.ofMinutes(1)));
        OutboxMessage message = service.claim("worker-a", 1, NOW).toCompletableFuture().join().get(0);

        assertThatThrownBy(() -> service.deliver(message).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(OutboxException.class);
        assertThat(row("event-a").status()).isEqualTo(OutboxStatus.DEAD_LETTER.name());
    }

    @Test
    void retryPolicyCapsBackoffAndSaturatesAtInstantMaximum() {
        RetryPolicy policy = new RetryPolicy(3, Duration.ofSeconds(2), Duration.ofSeconds(8));

        assertThat(policy.nextAvailableAt(1, NOW)).isEqualTo(NOW.plusSeconds(2));
        assertThat(policy.nextAvailableAt(3, NOW)).isEqualTo(NOW.plusSeconds(8));
        assertThat(policy.nextAvailableAt(Integer.MAX_VALUE, Instant.MAX)).isEqualTo(Instant.MAX);
    }

    private OutboxDeliveryService service(EventPublisher publisher, RetryPolicy retryPolicy) {
        return new OutboxDeliveryService(dataSource, outbox, publisher, retryPolicy, LEASE,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private EventPublisher confirmedPublisher() {
        return message -> CompletableFuture.completedFuture(
                new EventPublisher.PublicationResult(EventPublisher.PublicationResult.Outcome.CONFIRMED));
    }

    private void append(MemoryEvent event) {
        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            outbox.append(event, transaction).toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }
    }

    private List<OutboxMessage> claim(String workerId, String claimToken, int limit, Instant now, Instant leaseUntil) {
        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            List<OutboxMessage> claimed = outbox.claimBatch(workerId, claimToken, limit, now, leaseUntil, transaction)
                    .toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
            return claimed;
        }
    }

    private MemoryEvent event(String eventId) {
        return new MemoryEvent(eventId, "MEMORY_APPENDED", NAMESPACE, 1L, "aggregate-" + eventId, 1L,
                "payload-" + eventId, "hash-" + eventId, NOW.minusSeconds(30));
    }

    private OutboxRow row(String eventId) {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.prepareStatement("SELECT status, attempt_count, available_at, claim_worker_id, "
                     + "claim_token, lease_expires_at, published_at FROM outbox_event WHERE event_id = ?")) {
            statement.setString(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                return new OutboxRow(result.getString("status"), result.getInt("attempt_count"),
                        result.getString("available_at"), result.getString("claim_worker_id"),
                        result.getString("claim_token"), result.getString("lease_expires_at"),
                        result.getString("published_at"));
            }
        } catch (Exception exception) {
            throw new AssertionError("Could not read Outbox row", exception);
        }
    }

    private record OutboxRow(String status, int attempts, String availableAt, String workerId,
                             String claimToken, String leaseExpiresAt, String publishedAt) {
    }
}
