package com.agentmemory.spi;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.Namespace;

import java.util.Optional;
import java.util.concurrent.CompletionStage;

/** Transaction-aware asynchronous persistence contract for memory records. */
public interface MemoryRepository {
    CompletionStage<MemoryRecord> append(MemoryRecord memory, MemoryTransaction transaction);

    CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace,
                                                 MemoryTransaction transaction);

    CompletionStage<MemoryPage> query(MemoryStoreQuery query, MemoryTransaction transaction);
}
