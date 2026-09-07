package com.agentmemory.core;

import com.agentmemory.api.MemoryContent;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.MemoryType;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RelationType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class MemoryViewProjectorTest {
    private final MemoryViewProjector projector = new MemoryViewProjector();

    @Test
    void supersedesExcludesTheOldRecordTransitively() {
        MemoryRecord oldest = record("oldest", "tenant-a", "2026-01-01T00:00:00Z");
        MemoryRecord middle = record("middle", "tenant-a", "2026-01-02T00:00:00Z");
        MemoryRecord newest = record("newest", "tenant-a", "2026-01-03T00:00:00Z");

        List<MemoryRecord> effective = projector.project(
                List.of(oldest, middle, newest),
                List.of(relation(middle, oldest, RelationType.SUPERSEDES),
                        relation(newest, middle, RelationType.SUPERSEDES)));

        assertThat(effective).extracting(MemoryRecord::id).containsExactly(newest.id());
        assertThat(oldest.status()).isEqualTo(MemoryStatus.ACTIVE);
        assertThat(middle.status()).isEqualTo(MemoryStatus.ACTIVE);
    }

    @Test
    void retractsExcludesTheTargetRecord() {
        MemoryRecord withdrawn = record("withdrawn", "tenant-a", "2026-01-01T00:00:00Z");
        MemoryRecord retraction = record("retraction", "tenant-a", "2026-01-02T00:00:00Z");

        List<MemoryRecord> effective = projector.project(
                List.of(withdrawn, retraction),
                List.of(relation(retraction, withdrawn, RelationType.RETRACTS)));

        assertThat(effective).extracting(MemoryRecord::id).containsExactly(retraction.id());
    }

    @Test
    void contradictsLeavesBothVisibleAndDisputed() {
        MemoryRecord first = record("first", "tenant-a", "2026-01-01T00:00:00Z");
        MemoryRecord second = record("second", "tenant-a", "2026-01-02T00:00:00Z");

        List<MemoryRecord> effective = projector.project(
                List.of(first, second),
                List.of(relation(first, second, RelationType.CONTRADICTS)));

        assertThat(effective)
                .extracting(MemoryRecord::status)
                .containsExactly(MemoryStatus.DISPUTED, MemoryStatus.DISPUTED);
    }

    @Test
    void unrelatedRecordsRemainVisibleAndAreOrderedByNamespaceThenOccurredAt() {
        MemoryRecord laterInTenantA = record("later", "tenant-a", "2026-01-02T00:00:00Z");
        MemoryRecord tenantB = record("other-tenant", "tenant-b", "2026-01-01T00:00:00Z");
        MemoryRecord earlierInTenantA = record("earlier", "tenant-a", "2026-01-01T00:00:00Z");

        List<MemoryRecord> effective = projector.project(
                List.of(laterInTenantA, tenantB, earlierInTenantA), List.of());

        assertThat(effective).extracting(MemoryRecord::id)
                .containsExactly(earlierInTenantA.id(), laterInTenantA.id(), tenantB.id());
    }

    @Test
    void rejectsRelationsThatCrossTenants() {
        MemoryRecord tenantARecord = record("tenant-a-record", "tenant-a", "2026-01-01T00:00:00Z");
        MemoryRecord tenantBRecord = record("tenant-b-record", "tenant-b", "2026-01-01T00:00:00Z");

        assertThatIllegalArgumentException().isThrownBy(() -> projector.project(
                List.of(tenantARecord, tenantBRecord),
                List.of(relation(tenantARecord, tenantBRecord, RelationType.SUPERSEDES))))
                .withMessageContaining("tenant");
    }

    private static MemoryRelation relation(MemoryRecord from, MemoryRecord to, RelationType type) {
        return new MemoryRelation(from.id(), to.id(), type, Instant.parse("2026-01-04T00:00:00Z"), null);
    }

    private static MemoryRecord record(String id, String tenantId, String occurredAt) {
        return new MemoryRecord(
                new MemoryId(id),
                new Namespace(tenantId, "subject-a", "agent-a", null, "session-a"),
                MemoryType.SEMANTIC,
                MemoryScope.SESSION,
                MemoryRecord.LifecycleTier.SHORT_TERM,
                MemoryStatus.ACTIVE,
                new MemoryContent("content for " + id, "text/plain"),
                0.8,
                0.6,
                Instant.parse(occurredAt),
                Instant.parse("2026-01-04T00:00:00Z"),
                null,
                null,
                Set.of(new MemoryId("evidence-" + id)),
                Set.of(new MemoryId("root-evidence-" + id)),
                1L);
    }
}
