package com.agentmemory.store.memory;

import com.agentmemory.api.MemoryManager;
import com.agentmemory.core.DefaultMemoryAccessPolicy;
import com.agentmemory.core.DefaultMemoryManager;
import com.agentmemory.core.MemoryViewProjector;
import com.agentmemory.spi.MemoryStore;

import java.util.Objects;

/** Standard entry point for creating an embedded memory manager. */
public final class AgentMemory {
    private AgentMemory() {
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private MemoryStore store;

        private Builder() {
        }

        /** Configures a fresh deterministic in-memory store for this manager. */
        public Builder inMemory() {
            store = new InMemoryMemoryStore();
            return this;
        }

        /** Configures a caller-provided store implementation. */
        public Builder store(MemoryStore store) {
            this.store = Objects.requireNonNull(store, "store must not be null");
            return this;
        }

        public MemoryManager build() {
            if (store == null) {
                throw new IllegalStateException("a memory store must be configured before build");
            }
            return new DefaultMemoryManager(store, new DefaultMemoryAccessPolicy(), new MemoryViewProjector());
        }
    }
}
