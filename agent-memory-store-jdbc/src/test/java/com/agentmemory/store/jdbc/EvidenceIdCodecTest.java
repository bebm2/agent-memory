package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.agentmemory.api.MemoryId;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class EvidenceIdCodecTest {

    @Test
    void encodesEvidenceIdsAsStableSortedCanonicalValues() {
        Set<MemoryId> firstOrder = new LinkedHashSet<>(List.of(
                new MemoryId("zulu"), new MemoryId("alpha"), new MemoryId("mango")));
        Set<MemoryId> secondOrder = new LinkedHashSet<>(List.of(
                new MemoryId("mango"), new MemoryId("zulu"), new MemoryId("alpha")));

        assertThat(EvidenceIdCodec.encode(firstOrder)).isEqualTo("5:alpha5:mango4:zulu");
        assertThat(EvidenceIdCodec.encode(secondOrder)).isEqualTo("5:alpha5:mango4:zulu");
    }
}
