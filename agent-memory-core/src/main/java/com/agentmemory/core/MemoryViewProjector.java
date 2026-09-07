package com.agentmemory.core;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Produces the effective, relation-aware view of immutable memory records. */
public final class MemoryViewProjector {
    private static final Set<MemoryStatus> EXCLUDED_STATUSES = Set.of(
            MemoryStatus.SUPERSEDED, MemoryStatus.RETRACTED,
            MemoryStatus.EXPIRED, MemoryStatus.DELETED);

    private static final Comparator<Namespace> NAMESPACE_ORDER = Comparator
            .comparing(Namespace::tenantId)
            .thenComparing(Namespace::subjectId)
            .thenComparing(Namespace::agentId, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(Namespace::agentGroupId, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(Namespace::sessionId, Comparator.nullsFirst(Comparator.naturalOrder()));

    /**
     * Projects an immutable effective view. Correction relations can exclude their
     * targets transitively, while unresolved contradictions retain both records as disputed.
     */
    public List<MemoryRecord> project(List<MemoryRecord> records, List<MemoryRelation> relations) {
        Objects.requireNonNull(records, "records must not be null");
        Objects.requireNonNull(relations, "relations must not be null");

        Map<MemoryId, MemoryRecord> recordsById = indexRecords(records);
        Map<MemoryId, List<MemoryRelation>> correctionAdjacency = new HashMap<>();
        List<MemoryRelation> contradictions = new ArrayList<>();

        for (MemoryRelation relation : relations) {
            validateRelation(relation, recordsById);
            if (isCorrection(relation.type())) {
                correctionAdjacency.computeIfAbsent(relation.fromId(), ignored -> new ArrayList<>()).add(relation);
            } else if (relation.type() == RelationType.CONTRADICTS) {
                contradictions.add(relation);
            }
        }

        Set<MemoryId> excluded = initiallyExcluded(records);
        for (List<MemoryRelation> outgoingRelations : correctionAdjacency.values()) {
            for (MemoryRelation relation : outgoingRelations) {
                excludeTransitively(relation.toId(), correctionAdjacency, excluded);
            }
        }

        Set<MemoryId> disputed = unresolvedContradictions(contradictions, excluded);
        return records.stream()
                .filter(Objects::nonNull)
                .filter(record -> !excluded.contains(record.id()))
                .map(record -> disputed.contains(record.id()) ? record.withStatus(MemoryStatus.DISPUTED) : record)
                .sorted(Comparator.comparing(MemoryRecord::namespace, NAMESPACE_ORDER)
                        .thenComparing(MemoryRecord::occurredAt)
                        .thenComparing(record -> record.id().value()))
                .toList();
    }

    private static Map<MemoryId, MemoryRecord> indexRecords(List<MemoryRecord> records) {
        Map<MemoryId, MemoryRecord> recordsById = new HashMap<>();
        for (MemoryRecord record : records) {
            Objects.requireNonNull(record, "records must not contain null");
            MemoryRecord previous = recordsById.putIfAbsent(record.id(), record);
            if (previous != null) {
                throw new IllegalArgumentException("records must not contain duplicate id: " + record.id().value());
            }
        }
        return recordsById;
    }

    private static void validateRelation(MemoryRelation relation, Map<MemoryId, MemoryRecord> recordsById) {
        Objects.requireNonNull(relation, "relations must not contain null");
        MemoryRecord from = recordsById.get(relation.fromId());
        MemoryRecord to = recordsById.get(relation.toId());
        if (from == null || to == null) {
            throw new IllegalArgumentException("relation endpoints must be present in records");
        }
        if (!from.namespace().tenantId().equals(to.namespace().tenantId())) {
            throw new IllegalArgumentException("relations must not cross tenant boundaries");
        }
    }

    private static boolean isCorrection(RelationType type) {
        return type == RelationType.SUPERSEDES || type == RelationType.RETRACTS;
    }

    private static Set<MemoryId> initiallyExcluded(List<MemoryRecord> records) {
        Set<MemoryId> excluded = new HashSet<>();
        for (MemoryRecord record : records) {
            if (record != null && EXCLUDED_STATUSES.contains(record.status())) {
                excluded.add(record.id());
            }
        }
        return excluded;
    }

    private static void excludeTransitively(
            MemoryId firstTarget,
            Map<MemoryId, List<MemoryRelation>> correctionAdjacency,
            Set<MemoryId> excluded) {
        ArrayDeque<MemoryId> pending = new ArrayDeque<>();
        pending.add(firstTarget);
        while (!pending.isEmpty()) {
            MemoryId target = pending.removeFirst();
            if (!excluded.add(target)) {
                continue;
            }
            for (MemoryRelation relation : correctionAdjacency.getOrDefault(target, List.of())) {
                pending.addLast(relation.toId());
            }
        }
    }

    private static Set<MemoryId> unresolvedContradictions(
            List<MemoryRelation> contradictions, Set<MemoryId> excluded) {
        Set<MemoryId> disputed = new HashSet<>();
        for (MemoryRelation contradiction : contradictions) {
            if (!excluded.contains(contradiction.fromId()) && !excluded.contains(contradiction.toId())) {
                disputed.add(contradiction.fromId());
                disputed.add(contradiction.toId());
            }
        }
        return disputed;
    }
}
