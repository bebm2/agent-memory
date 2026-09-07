package com.agentmemory.api;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Immutable completed recall snapshot, including its source evidence references. */
public record RecallResult(List<MemoryRecord> records, Status status, long watermark, Set<MemoryId> evidenceIds) {
    public enum Status {
        COMPLETE
    }

    public RecallResult {
        records = List.copyOf(Objects.requireNonNull(records, "records must not be null"));
        status = Objects.requireNonNull(status, "status must not be null");
        if (watermark < 0) {
            throw new IllegalArgumentException("watermark must not be negative");
        }
        evidenceIds = Set.copyOf(Objects.requireNonNull(evidenceIds, "evidenceIds must not be null"));
    }

    /** Alias for consumers that use memory rather than record terminology. */
    public List<MemoryRecord> memories() {
        return records;
    }

    /** Alias for consumers that use evidence-reference terminology. */
    public Set<MemoryId> evidenceReferences() {
        return evidenceIds;
    }
}
