package com.agentmemory.api;

import java.util.Objects;

/** Identifies the tenant and execution context to which memory belongs. */
public record Namespace(
        String tenantId,
        String subjectId,
        String agentId,
        String agentGroupId,
        String sessionId) {

    public Namespace {
        tenantId = requireNonBlank(tenantId, "tenantId");
        subjectId = requireNonBlank(subjectId, "subjectId");
        agentId = requireOptionalNonBlank(agentId, "agentId");
        agentGroupId = requireOptionalNonBlank(agentGroupId, "agentGroupId");
        sessionId = requireOptionalNonBlank(sessionId, "sessionId");
        if (sessionId != null && agentId == null) {
            throw new IllegalArgumentException("agentId is required when sessionId is present");
        }
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static String requireOptionalNonBlank(String value, String name) {
        return value == null ? null : requireNonBlank(value, name);
    }
}
