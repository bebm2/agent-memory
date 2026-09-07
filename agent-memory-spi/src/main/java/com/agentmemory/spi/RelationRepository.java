package com.agentmemory.spi;

import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;

import java.util.List;
import java.util.concurrent.CompletionStage;

/** Transaction-aware asynchronous persistence contract for memory relations. */
public interface RelationRepository {
    CompletionStage<Void> append(Namespace namespace, List<MemoryRelation> relations,
                                 MemoryTransaction transaction);

    CompletionStage<List<MemoryRelation>> find(Namespace namespace, MemoryTransaction transaction);
}
