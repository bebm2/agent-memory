package com.agentmemory.spi;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/**
 * Framework-neutral asynchronous persistence contract for immutable memories.
 * A memory's authoritative identity is its tenant, every namespace dimension,
 * and memory ID; the same ID may therefore exist in two namespaces of one tenant.
 */
public interface MemoryStore {
    CompletionStage<MemoryRecord> append(MemoryRecord memory);

    CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace);

    CompletionStage<MemoryPage> query(MemoryStoreQuery query);

    /**
     * Appends relations whose endpoints already exist in {@code namespace}.
     * The namespace qualifies otherwise tenant-local memory IDs and prevents
     * relation writes from being resolved across tenants.
     */
    CompletionStage<Void> appendRelations(Namespace namespace, List<MemoryRelation> relations);

    CompletionStage<List<MemoryRelation>> relations(Namespace namespace);

    /**
     * Returns the monotonic namespace-local mutation watermark. A caller that
     * observes the same value before and after reading records and relations
     * has a coherent completed snapshot for that namespace.
     */
    CompletionStage<Long> watermark(Namespace namespace);

    /** Signals that an existing memory ID was appended with a different immutable record. */
    final class DuplicateMemoryException extends RuntimeException {
        public DuplicateMemoryException(MemoryId id) {
            super("memory already exists with different content: " + id.value());
        }
    }

    /** Signals that a relation cannot be appended to the namespace-local graph. */
    final class InvalidRelationException extends RuntimeException {
        public InvalidRelationException(String message) {
            super(message);
        }
    }
}
