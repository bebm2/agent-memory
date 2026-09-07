package com.agentmemory.core;

import com.agentmemory.api.AccessDecision;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.Namespace;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DefaultMemoryAccessPolicyTest {
    private final DefaultMemoryAccessPolicy policy = new DefaultMemoryAccessPolicy();
    private final Namespace actor = new Namespace("tenant-a", "user-a", "agent-a", "group-a", "session-a");

    @Test
    void deniesCrossTenantBeforeMatchingSession() {
        var target = new DefaultMemoryAccessPolicy.Target(
                new Namespace("tenant-b", "user-a", "agent-a", "group-a", "session-a"),
                MemoryScope.SESSION, false);

        assertThat(policy.canRead(actor, target)).isEqualTo(AccessDecision.DENY_CROSS_TENANT);
        assertThat(policy.canWrite(actor, target)).isEqualTo(AccessDecision.DENY_CROSS_TENANT);
    }

    @Test
    void permitsReadsAndWritesWithinTheSameSession() {
        var target = target(actor, MemoryScope.SESSION, false);

        assertThat(policy.canRead(actor, target)).isEqualTo(AccessDecision.ALLOW);
        assertThat(policy.canWrite(actor, target)).isEqualTo(AccessDecision.ALLOW);
    }

    @Test
    void doesNotTreatASessionWithAnotherAgentAsTheSameSession() {
        var target = new DefaultMemoryAccessPolicy.Target(
                new Namespace("tenant-a", "user-a", "agent-b", "group-a", "session-a"),
                MemoryScope.SESSION, false);

        assertThat(policy.canRead(actor, target)).isEqualTo(AccessDecision.DENY_SCOPE);
        assertThat(policy.canWrite(actor, target)).isEqualTo(AccessDecision.DENY_SCOPE);
    }

    @Test
    void permitsAgentToReadItsOtherSessionsButNotWriteThem() {
        var target = new DefaultMemoryAccessPolicy.Target(
                new Namespace("tenant-a", "user-a", "agent-a", "group-a", "session-b"),
                MemoryScope.SESSION, false);

        assertThat(policy.canRead(actor, target)).isEqualTo(AccessDecision.ALLOW);
        assertThat(policy.canWrite(actor, target)).isEqualTo(AccessDecision.DENY_SCOPE);
    }

    @Test
    void permitsGroupReadsOnlyWhenExplicitlyShared() {
        var unshared = target(new Namespace("tenant-a", "user-b", "agent-b", "group-a", null), MemoryScope.AGENT_GROUP, false);
        var shared = target(new Namespace("tenant-a", "user-b", "agent-b", "group-a", null), MemoryScope.AGENT_GROUP, true);

        assertThat(policy.canRead(actor, unshared)).isEqualTo(AccessDecision.DENY_SCOPE);
        assertThat(policy.canRead(actor, shared)).isEqualTo(AccessDecision.ALLOW);
    }

    @Test
    void permitsUserReadsOnlyForUserScopedMemories() {
        var userMemory = target(new Namespace("tenant-a", "user-a", "agent-b", null, null), MemoryScope.USER, false);
        var agentMemory = target(new Namespace("tenant-a", "user-a", "agent-b", null, null), MemoryScope.AGENT, false);

        assertThat(policy.canRead(actor, userMemory)).isEqualTo(AccessDecision.ALLOW);
        assertThat(policy.canRead(actor, agentMemory)).isEqualTo(AccessDecision.DENY_SCOPE);
    }

    private DefaultMemoryAccessPolicy.Target target(Namespace namespace, MemoryScope scope, boolean sharedWithGroup) {
        return new DefaultMemoryAccessPolicy.Target(namespace, scope, sharedWithGroup);
    }
}
