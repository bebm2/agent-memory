package com.agentmemory.store.memory;

import com.agentmemory.api.MemoryManager;
import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryInput;
import com.agentmemory.api.MemoryQuery;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class AgentMemoryTest {
    @Test
    void createsANewInMemoryManagerForEachConfiguredBuilder() {
        MemoryManager first = AgentMemory.builder().inMemory().build();
        MemoryManager second = AgentMemory.builder().inMemory().build();
        Namespace namespace = new Namespace("tenant-a", "subject-a", "agent-a", null, "session-a");
        MemoryRecord stored = first.remember(namespace, new MemoryInput(
                        new MemoryId("one"), MemoryType.SEMANTIC, MemoryScope.SESSION,
                        MemoryRecord.LifecycleTier.SHORT_TERM, new MemoryContent("one", "text/plain"),
                        1.0, 1.0, Instant.parse("2026-09-02T00:00:00Z"), null, null,
                        Set.of(), Set.of(), 1L))
                .toCompletableFuture().join();

        assertThat(first).isNotSameAs(second);
        assertThat(first.recall(namespace, MemoryQuery.all(namespace)).toCompletableFuture().join().records())
                .containsExactly(stored);
        assertThat(second.recall(namespace, MemoryQuery.all(namespace)).toCompletableFuture().join().records())
                .isEmpty();
    }

    @Test
    void rejectsBuildWithoutAConfiguredStore() {
        assertThatIllegalStateException().isThrownBy(() -> AgentMemory.builder().build());
    }
}
