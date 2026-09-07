package com.agentmemory.core;

import com.agentmemory.api.AccessDecision;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.Namespace;

import java.util.Objects;

/** Conservative default policy for namespace-scoped memory access. */
public final class DefaultMemoryAccessPolicy {
    public AccessDecision canRead(Namespace actor, Target target) {
        AccessDecision tenantDecision = tenantDecision(actor, target);
        if (tenantDecision != AccessDecision.ALLOW) {
            return tenantDecision;
        }

        Namespace targetNamespace = target.namespace();
        return switch (target.scope()) {
            case SESSION -> sameSession(actor, targetNamespace) || sameAgent(actor, targetNamespace)
                    ? AccessDecision.ALLOW : AccessDecision.DENY_SCOPE;
            case AGENT -> sameAgent(actor, targetNamespace)
                    ? AccessDecision.ALLOW : AccessDecision.DENY_SCOPE;
            case AGENT_GROUP -> target.sharedWithGroup() && sameGroup(actor, targetNamespace)
                    ? AccessDecision.ALLOW : AccessDecision.DENY_SCOPE;
            case USER -> actor.subjectId().equals(targetNamespace.subjectId())
                    ? AccessDecision.ALLOW : AccessDecision.DENY_SCOPE;
            case TENANT -> AccessDecision.DENY_SCOPE;
        };
    }

    public AccessDecision canWrite(Namespace actor, Target target) {
        AccessDecision tenantDecision = tenantDecision(actor, target);
        if (tenantDecision != AccessDecision.ALLOW) {
            return tenantDecision;
        }
        return target.scope() == MemoryScope.SESSION && sameSession(actor, target.namespace())
                ? AccessDecision.ALLOW : AccessDecision.DENY_SCOPE;
    }

    public AccessDecision canRead(Namespace actor, Namespace target, MemoryScope scope, boolean sharedWithGroup) {
        return canRead(actor, new Target(target, scope, sharedWithGroup));
    }

    public AccessDecision canWrite(Namespace actor, Namespace target, MemoryScope scope, boolean sharedWithGroup) {
        return canWrite(actor, new Target(target, scope, sharedWithGroup));
    }

    private static AccessDecision tenantDecision(Namespace actor, Target target) {
        Objects.requireNonNull(actor, "actor must not be null");
        Objects.requireNonNull(target, "target must not be null");
        return actor.tenantId().equals(target.namespace().tenantId())
                ? AccessDecision.ALLOW : AccessDecision.DENY_CROSS_TENANT;
    }

    private static boolean sameSession(Namespace actor, Namespace target) {
        return sameAgent(actor, target)
                && actor.sessionId() != null
                && actor.sessionId().equals(target.sessionId());
    }

    private static boolean sameAgent(Namespace actor, Namespace target) {
        return actor.agentId() != null && actor.agentId().equals(target.agentId());
    }

    private static boolean sameGroup(Namespace actor, Namespace target) {
        return actor.agentGroupId() != null && actor.agentGroupId().equals(target.agentGroupId());
    }

    /** Immutable authorization facts associated with a memory access target. */
    public record Target(Namespace namespace, MemoryScope scope, boolean sharedWithGroup) {
        public Target {
            Objects.requireNonNull(namespace, "namespace must not be null");
            Objects.requireNonNull(scope, "scope must not be null");
            if (scope == MemoryScope.SESSION && namespace.sessionId() == null) {
                throw new IllegalArgumentException("session-scoped targets require a sessionId");
            }
            if (scope == MemoryScope.AGENT && namespace.agentId() == null) {
                throw new IllegalArgumentException("agent-scoped targets require an agentId");
            }
            if (scope == MemoryScope.AGENT_GROUP && namespace.agentGroupId() == null) {
                throw new IllegalArgumentException("agent-group-scoped targets require an agentGroupId");
            }
        }
    }
}
