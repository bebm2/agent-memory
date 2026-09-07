package com.agentmemory.testkit;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class BuildSmokeTest {
    @Test
    void foundationModulesAreLoadable() throws ClassNotFoundException {
        assertThat(Class.forName("com.agentmemory.api.MemoryManager")).isNotNull();
    }
}
