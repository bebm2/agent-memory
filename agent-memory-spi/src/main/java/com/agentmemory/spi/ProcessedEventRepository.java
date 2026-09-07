package com.agentmemory.spi;

import java.time.Instant;
import java.util.concurrent.CompletionStage;

public interface ProcessedEventRepository {
    CompletionStage<Boolean> begin(String consumerId, String eventId, Instant startedAt,
            MemoryTransaction transaction);
    CompletionStage<Void> markProcessed(String consumerId, String eventId, String resultHash,
            Instant processedAt, MemoryTransaction transaction);
}
