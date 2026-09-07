package com.agentmemory.spi;

import java.util.concurrent.CompletionStage;

/** Unit of work spanning related memory and relation writes. */
public interface MemoryTransaction extends AutoCloseable {
    CompletionStage<Long> commit();

    CompletionStage<Void> rollback();

    @Override
    void close();
}
