package com.agentmemory.store.jdbc;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Immutable, bounded exponential backoff policy for known publication failures. */
public final class RetryPolicy {

    private final int maximumAttempts;
    private final Duration initialDelay;
    private final Duration maximumDelay;

    public RetryPolicy(int maximumAttempts, Duration initialDelay, Duration maximumDelay) {
        if (maximumAttempts < 1) {
            throw new IllegalArgumentException("maximumAttempts must be at least one");
        }
        this.maximumAttempts = maximumAttempts;
        this.initialDelay = positive(initialDelay, "initialDelay");
        this.maximumDelay = positive(maximumDelay, "maximumDelay");
        if (this.initialDelay.compareTo(this.maximumDelay) > 0) {
            throw new IllegalArgumentException("initialDelay must not exceed maximumDelay");
        }
    }

    public int maximumAttempts() {
        return maximumAttempts;
    }

    public Instant nextAvailableAt(int attempts, Instant now) {
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts must be at least one");
        }
        Instant base = Objects.requireNonNull(now, "now must not be null");
        Duration delay = initialDelay;
        for (int attempt = 1; attempt < attempts && delay.compareTo(maximumDelay) < 0; attempt++) {
            delay = doubledOrMaximum(delay);
        }
        if (delay.compareTo(maximumDelay) > 0) {
            delay = maximumDelay;
        }
        try {
            return base.plus(delay);
        } catch (RuntimeException exception) {
            return Instant.MAX;
        }
    }

    private Duration doubledOrMaximum(Duration delay) {
        try {
            Duration doubled = delay.multipliedBy(2);
            return doubled.compareTo(maximumDelay) > 0 ? maximumDelay : doubled;
        } catch (ArithmeticException exception) {
            return maximumDelay;
        }
    }

    private static Duration positive(Duration value, String name) {
        Duration duration = Objects.requireNonNull(value, name + " must not be null");
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return duration;
    }
}
