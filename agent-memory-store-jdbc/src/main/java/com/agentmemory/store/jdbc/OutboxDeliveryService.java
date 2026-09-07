package com.agentmemory.store.jdbc;

import com.agentmemory.api.OutboxMessage;
import com.agentmemory.spi.EventPublisher;
import com.agentmemory.spi.OutboxException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import javax.sql.DataSource;

/** Explicitly invoked Outbox delivery coordinator; it owns neither a scheduler nor a thread pool. */
public final class OutboxDeliveryService {

    private final DataSource dataSource;
    private final JdbcOutboxRepository outbox;
    private final EventPublisher publisher;
    private final RetryPolicy retryPolicy;
    private final Duration leaseDuration;
    private final Clock clock;

    public OutboxDeliveryService(DataSource dataSource, JdbcOutboxRepository outbox, EventPublisher publisher,
                                 RetryPolicy retryPolicy, Duration leaseDuration, Clock clock) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
        this.publisher = Objects.requireNonNull(publisher, "publisher must not be null");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
        this.leaseDuration = positive(leaseDuration, "leaseDuration");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public CompletionStage<List<OutboxMessage>> claim(String workerId, int limit, Instant now) {
        try {
            String worker = nonBlank(workerId, "workerId");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be at least one");
            }
            Instant claimTime = Objects.requireNonNull(now, "now must not be null");
            Instant leaseUntil = claimTime.plus(leaseDuration);
            String claimToken = ClaimToken.create(worker);
            return CompletableFuture.completedFuture(inTransaction(transaction -> outbox.claimBatch(worker, claimToken,
                    limit, claimTime, leaseUntil, transaction).toCompletableFuture().join()));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    public CompletionStage<Void> deliver(OutboxMessage message) {
        OutboxMessage claimed = Objects.requireNonNull(message, "message must not be null");
        if (claimed.status() != com.agentmemory.api.OutboxStatus.CLAIMED) {
            return CompletableFuture.failedFuture(new OutboxException("Only claimed Outbox messages can be delivered"));
        }
        try {
            ClaimToken.workerId(claimed.claimToken());
            CompletionStage<EventPublisher.PublicationResult> publication = publisher.publish(claimed);
            if (publication == null) {
                return CompletableFuture.failedFuture(new OutboxException("Publisher returned no publication stage"));
            }
            return publication.handle((result, failure) -> new PublicationOutcome(result, failure))
                    .thenCompose(outcome -> completeDelivery(claimed, outcome));
        } catch (RuntimeException exception) {
            return completeDelivery(claimed, new PublicationOutcome(null, exception));
        }
    }

    private CompletionStage<Void> completeDelivery(OutboxMessage message, PublicationOutcome outcome) {
        try {
            Instant now = clock.instant();
            if (outcome.failure() == null && outcome.result() != null
                    && outcome.result().outcome() == EventPublisher.PublicationResult.Outcome.CONFIRMED) {
                inTransaction(transaction -> {
                    outbox.markPublished(message.event().eventId(), message.claimToken(), now, transaction)
                            .toCompletableFuture().join();
                    return null;
                });
                return CompletableFuture.completedFuture(null);
            }
            if (outcome.failure() != null) {
                boolean deadLetter = message.attempts() >= retryPolicy.maximumAttempts();
                Instant availableAt = deadLetter ? now : retryPolicy.nextAvailableAt(message.attempts(), now);
                inTransaction(transaction -> {
                    outbox.markFailedAt(message.event().eventId(), message.claimToken(), availableAt, deadLetter,
                                    now, transaction)
                            .toCompletableFuture().join();
                    return null;
                });
                return CompletableFuture.completedFuture(null);
            }
            if (message.attempts() >= retryPolicy.maximumAttempts()) {
                inTransaction(transaction -> {
                    outbox.markFailedAt(message.event().eventId(), message.claimToken(), now, true,
                            now, transaction).toCompletableFuture().join();
                    return null;
                });
                return CompletableFuture.failedFuture(new OutboxException(
                        "Publisher outcome is unknown; Outbox event moved to dead letter at attempt limit"));
            }
            return CompletableFuture.failedFuture(new OutboxException(
                    "Publisher outcome is unknown; claim will recover after its lease expires"));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(unwrap(exception));
        }
    }

    private <T> T inTransaction(Work<T> work) {
        try (JdbcMemoryTransaction transaction = JdbcMemoryTransaction.open(dataSource)) {
            T result = work.run(transaction);
            transaction.commit().toCompletableFuture().join();
            return result;
        }
    }

    private static Throwable unwrap(RuntimeException exception) {
        return exception instanceof CompletionException && exception.getCause() != null
                ? exception.getCause() : exception;
    }

    private static String nonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static Duration positive(Duration value, String name) {
        Duration duration = Objects.requireNonNull(value, name + " must not be null");
        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return duration;
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(JdbcMemoryTransaction transaction);
    }

    private record PublicationOutcome(EventPublisher.PublicationResult result, Throwable failure) {
    }
}
