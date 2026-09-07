package com.agentmemory.api;

import java.time.Instant;
import java.util.Objects;

/** Immutable delivery state associated with an event. */
public record OutboxMessage(MemoryEvent event, OutboxStatus status, int attempts,
                            Instant availableAt, Instant claimedUntil, String claimToken) {
    public OutboxMessage {
        event = Objects.requireNonNull(event, "event must not be null");
        status = Objects.requireNonNull(status, "status must not be null");
        availableAt = Objects.requireNonNull(availableAt, "availableAt must not be null");
        if (attempts < 0) throw new IllegalArgumentException("attempts must not be negative");
        if (status == OutboxStatus.CLAIMED && (claimToken == null || claimToken.isBlank() || claimedUntil == null))
            throw new IllegalArgumentException("claimed messages require claimToken and claimedUntil");
        if (status != OutboxStatus.CLAIMED && (claimToken != null || claimedUntil != null))
            throw new IllegalArgumentException("only claimed messages may have claim state");
    }
}
