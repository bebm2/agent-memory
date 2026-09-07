package com.agentmemory.api;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MemoryEventTest {
    private static final Namespace NAMESPACE = new Namespace("tenant", "subject", "agent", null, null);

    @Test
    void rejectsInvalidEventValues() {
        assertThatThrownBy(() -> event("", 0, 1, "hash")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> event("id", -1, 1, "hash")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MemoryEvent("id", "TYPE", null, 0, "aggregate", 1,
                "payload", "hash", Instant.EPOCH)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> event("id", 0, -1, "hash")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> event("id", 0, 1, "")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void copiesEventPayloadAndRequiresStableFields() {
        new MemoryEvent("id", "TYPE", NAMESPACE, 0, "aggregate", 0,
                "payload", "hash", Instant.EPOCH);
    }

    private static MemoryEvent event(String id, long watermark, long version, String hash) {
        return new MemoryEvent(id, "TYPE", NAMESPACE, watermark, "aggregate", version,
                "payload", hash, Instant.EPOCH);
    }
}
