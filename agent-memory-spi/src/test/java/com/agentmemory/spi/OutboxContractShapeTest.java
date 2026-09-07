package com.agentmemory.spi;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Instant;
import java.util.concurrent.CompletionStage;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxContractShapeTest {
    @Test
    void contractsAreAsyncAndTransactionAware() throws Exception {
        assertStage(OutboxRepository.class, "append", 2);
        assertStage(OutboxRepository.class, "claimBatch", 6);
        assertStage(OutboxRepository.class, "markPublished", 4);
        assertStage(OutboxRepository.class, "markFailed", 5);
        assertStage(ProcessedEventRepository.class, "begin", 4);
        assertStage(ProcessedEventRepository.class, "markProcessed", 5);
        Method publish = EventPublisher.class.getMethod("publish", Class.forName("com.agentmemory.api.OutboxMessage"));
        assertThat(publish.getReturnType()).isEqualTo(CompletionStage.class);
        assertThat(EventPublisher.PublicationResult.Outcome.values())
                .containsExactly(EventPublisher.PublicationResult.Outcome.CONFIRMED,
                        EventPublisher.PublicationResult.Outcome.UNKNOWN);
        assertThat(Arrays.stream(EventPublisher.PublicationResult.class.getDeclaredMethods())
                .noneMatch(method -> method.getName().equals("confirmed"))).isTrue();
        assertThat(EventPublisher.PublicationResult.class.getRecordComponents()[0].getType())
                .isEqualTo(EventPublisher.PublicationResult.Outcome.class);
        assertThat(OutboxException.class.getSuperclass()).isEqualTo(RuntimeException.class);
    }

    private static void assertStage(Class<?> type, String name, int count) {
        Method method = java.util.Arrays.stream(type.getMethods())
                .filter(m -> m.getName().equals(name) && m.getParameterCount() == count)
                .findFirst().orElseThrow();
        assertThat(method.getReturnType()).isEqualTo(CompletionStage.class);
        assertThat(java.util.Arrays.stream(method.getParameterTypes())
                .anyMatch(t -> t == MemoryTransaction.class)).isTrue();
    }
}
