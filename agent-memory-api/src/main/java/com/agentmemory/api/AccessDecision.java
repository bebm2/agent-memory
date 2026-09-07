package com.agentmemory.api;

/** Result of evaluating a memory access request. */
public enum AccessDecision {
    ALLOW,
    DENY_CROSS_TENANT,
    DENY_SCOPE
}
