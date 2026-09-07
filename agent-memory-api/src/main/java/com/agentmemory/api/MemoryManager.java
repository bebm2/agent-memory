package com.agentmemory.api;

import java.util.concurrent.CompletionStage;

/** Framework-neutral entry point for explicit memory writes, reads, and relations. */
public interface MemoryManager {
    CompletionStage<MemoryRecord> remember(Namespace namespace, MemoryInput input);

    CompletionStage<RecallResult> recall(Namespace namespace, MemoryQuery query);

    CompletionStage<Void> relate(Namespace namespace, MemoryRelation relation);
}
