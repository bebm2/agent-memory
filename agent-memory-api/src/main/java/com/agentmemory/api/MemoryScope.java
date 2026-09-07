package com.agentmemory.api;

/** Visibility scopes, declared from narrowest to broadest. */
public enum MemoryScope {
    SESSION,
    AGENT,
    AGENT_GROUP,
    USER,
    TENANT
}
