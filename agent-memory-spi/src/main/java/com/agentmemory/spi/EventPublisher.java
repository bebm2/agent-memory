package com.agentmemory.spi;

import com.agentmemory.api.OutboxMessage;
import java.util.concurrent.CompletionStage;

public interface EventPublisher {
    CompletionStage<PublicationResult> publish(OutboxMessage message);

    record PublicationResult(Outcome outcome) {
        public enum Outcome { CONFIRMED, UNKNOWN }
    }
}
