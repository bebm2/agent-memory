package com.agentmemory.spi;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.concurrent.CompletionStage;

import static org.assertj.core.api.Assertions.assertThat;

class RepositoryContractShapeTest {
    @Test
    void repositoryMethodsAreTransactionAwareAndAsynchronous() throws Exception {
        Class<?> memoryRepository = Class.forName("com.agentmemory.spi.MemoryRepository");
        Class<?> relationRepository = Class.forName("com.agentmemory.spi.RelationRepository");
        Class<?> transaction = Class.forName("com.agentmemory.spi.MemoryTransaction");

        assertStageMethod(memoryRepository, "append", 2);
        assertStageMethod(memoryRepository, "get", 3);
        assertStageMethod(memoryRepository, "query", 2);
        assertStageMethod(relationRepository, "append", 3);
        assertStageMethod(relationRepository, "find", 2);
        assertStageMethod(transaction, "commit", 0, false);
        assertStageMethod(transaction, "rollback", 0, false);

        Method close = transaction.getMethod("close");
        assertThat(close.getReturnType()).isEqualTo(void.class);
    }

    private static void assertStageMethod(Class<?> type, String name, int parameterCount) {
        assertStageMethod(type, name, parameterCount, true);
    }

    private static void assertStageMethod(Class<?> type, String name, int parameterCount,
                                          boolean requiresTransaction) {
        Method method = java.util.Arrays.stream(type.getMethods())
                .filter(candidate -> candidate.getName().equals(name)
                        && candidate.getParameterCount() == parameterCount)
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing method: " + name));
        assertThat(method.getReturnType()).isEqualTo(CompletionStage.class);
        if (requiresTransaction) {
            Parameter transactionParameter = java.util.Arrays.stream(method.getParameters())
                    .filter(parameter -> parameter.getType().getSimpleName().equals("MemoryTransaction"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("missing transaction parameter: " + name));
            assertThat(transactionParameter.getType().getName())
                    .isEqualTo("com.agentmemory.spi.MemoryTransaction");
        }
    }
}
