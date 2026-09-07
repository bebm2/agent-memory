package com.agentmemory.store.memory;

import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe, namespace-partitioned append-only relation storage. */
final class InMemoryRelationStore {
    private final ConcurrentMap<Namespace, NamespaceRelations> relationsByNamespace = new ConcurrentHashMap<>();

    int append(Namespace namespace, List<MemoryRelation> relations) {
        Objects.requireNonNull(namespace, "namespace must not be null");
        List<MemoryRelation> snapshot = List.copyOf(Objects.requireNonNull(relations, "relations must not be null"));
        NamespaceRelations namespaceRelations = relationsByNamespace.computeIfAbsent(namespace,
                ignored -> new NamespaceRelations());
        int appended = 0;
        for (MemoryRelation relation : snapshot) {
            if (namespaceRelations.append(Objects.requireNonNull(relation, "relations must not contain null"))) {
                appended++;
            }
        }
        return appended;
    }

    List<MemoryRelation> relations(Namespace namespace) {
        Objects.requireNonNull(namespace, "namespace must not be null");
        NamespaceRelations namespaceRelations = relationsByNamespace.get(namespace);
        return namespaceRelations == null ? List.of() : namespaceRelations.snapshot();
    }

    private static final class NamespaceRelations {
        private final ConcurrentMap<MemoryRelation, Boolean> knownRelations = new ConcurrentHashMap<>();
        private final ConcurrentSkipListMap<Long, MemoryRelation> appendOrder = new ConcurrentSkipListMap<>();
        private final AtomicLong nextSequence = new AtomicLong();

        private synchronized boolean append(MemoryRelation relation) {
            if (knownRelations.putIfAbsent(relation, Boolean.TRUE) == null) {
                appendOrder.put(nextSequence.incrementAndGet(), relation);
                return true;
            }
            return false;
        }

        private synchronized List<MemoryRelation> snapshot() {
            return List.copyOf(new ArrayList<>(appendOrder.values()));
        }
    }
}
