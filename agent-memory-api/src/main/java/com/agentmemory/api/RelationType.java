package com.agentmemory.api;

/** Typed, append-only relationships between memory records. */
public enum RelationType {
    SUPPORTS,
    UPDATES,
    SUPERSEDES,
    CONTRADICTS,
    RETRACTS,
    SCOPE_REFINES,
    DERIVED_FROM,
    SUMMARIZES
}
