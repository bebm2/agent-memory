package com.agentmemory.spi;

import com.agentmemory.api.MemoryRecord;

import java.util.List;
import java.util.Objects;

/** Immutable page of records and an implementation-defined continuation cursor. */
public record MemoryPage(List<MemoryRecord> records, String nextCursor, boolean hasMore) {
    public MemoryPage {
        records = List.copyOf(Objects.requireNonNull(records, "records must not be null"));
        if (hasMore && (nextCursor == null || nextCursor.isBlank())) {
            throw new IllegalArgumentException("nextCursor is required when hasMore is true");
        }
        if (!hasMore && nextCursor != null) {
            throw new IllegalArgumentException("nextCursor must be null when hasMore is false");
        }
    }
}
