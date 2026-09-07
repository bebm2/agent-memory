package com.agentmemory.api;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class NamespaceTest {
    @Test
    void namespaceRequiresTenantAndSubject() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Namespace("", "u-1", "a-1", null, null));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Namespace("t-1", " ", "a-1", null, null));
    }

    @Test
    void sessionNamespaceRequiresAnAgent() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Namespace("t-1", "u-1", null, null, "s-1"));
    }

    @Test
    void scopesAreOrderedFromNarrowToBroad() {
        assertThat(MemoryScope.values()).containsExactly(
                MemoryScope.SESSION, MemoryScope.AGENT, MemoryScope.AGENT_GROUP,
                MemoryScope.USER, MemoryScope.TENANT);
    }

    @Test
    void identifiersRejectBlankValues() {
        assertThatIllegalArgumentException().isThrownBy(() -> new MemoryId(" "));
        assertThatIllegalArgumentException().isThrownBy(() -> new SubjectId(""));
    }
}
