package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryId;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Encodes evidence-ID sets for the {@code memory_record} evidence columns.
 *
 * <p>Version 1 encodes canonical ID values in lexicographic order as consecutive
 * {@code <UTF-16 length>:<value>} segments. Length prefixes keep the encoding
 * unambiguous when an ID contains a delimiter character.</p>
 */
final class EvidenceIdCodec {

    private EvidenceIdCodec() {
    }

    static String encode(Set<MemoryId> evidenceIds) {
        Objects.requireNonNull(evidenceIds, "evidenceIds must not be null");
        StringBuilder encoded = new StringBuilder();
        evidenceIds.stream()
                .map(MemoryId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(value -> encoded.append(value.length()).append(':').append(value));
        return encoded.toString();
    }

    static Set<MemoryId> decode(String encoded) {
        Objects.requireNonNull(encoded, "encoded evidence IDs must not be null");
        Set<MemoryId> evidenceIds = new LinkedHashSet<>();
        int position = 0;
        while (position < encoded.length()) {
            int separator = encoded.indexOf(':', position);
            if (separator < 0 || separator == position) {
                throw new IllegalArgumentException("Malformed encoded evidence IDs");
            }
            int length;
            try {
                length = Integer.parseInt(encoded.substring(position, separator));
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("Malformed encoded evidence IDs", exception);
            }
            int valueStart = separator + 1;
            int valueEnd = valueStart + length;
            if (length < 1 || valueEnd > encoded.length()) {
                throw new IllegalArgumentException("Malformed encoded evidence IDs");
            }
            evidenceIds.add(new MemoryId(encoded.substring(valueStart, valueEnd)));
            position = valueEnd;
        }
        return Set.copyOf(evidenceIds);
    }
}
