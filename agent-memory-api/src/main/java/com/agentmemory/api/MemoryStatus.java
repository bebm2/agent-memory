package com.agentmemory.api;

/** Effective lifecycle state used for recall and audit decisions. */
public enum MemoryStatus {
    ACTIVE,
    SUPERSEDED,
    RETRACTED,
    DISPUTED,
    EXPIRED,
    DELETED
}
