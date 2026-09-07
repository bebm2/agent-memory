package com.agentmemory.testkit;

import com.agentmemory.spi.MemoryStore;
import com.agentmemory.store.memory.InMemoryMemoryStore;

/** Binds the reusable store contract fixture to the in-memory adapter. */
class InMemoryMemoryStoreContractTest extends MemoryStoreContractTest {
    @Override
    protected MemoryStore createStore() {
        return new InMemoryMemoryStore();
    }
}
