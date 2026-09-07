package com.agentmemory.spi;

import com.agentmemory.api.MemoryEvent;
import com.agentmemory.api.OutboxMessage;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletionStage;

public interface OutboxRepository {
    CompletionStage<MemoryEvent> append(MemoryEvent event, MemoryTransaction transaction);
    CompletionStage<List<OutboxMessage>> claimBatch(String workerId, String claimToken, int limit,
            Instant now, Instant leaseUntil, MemoryTransaction transaction);
    CompletionStage<Void> markPublished(String eventId, String claimToken, Instant publishedAt,
            MemoryTransaction transaction);
    CompletionStage<Void> markFailed(String eventId, String claimToken, Instant availableAt,
            boolean deadLetter, MemoryTransaction transaction);
}
