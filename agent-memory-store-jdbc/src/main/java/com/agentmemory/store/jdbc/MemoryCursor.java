package com.agentmemory.store.jdbc;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.Namespace;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Versioned opaque continuation cursor for JDBC memory pages. */
final class MemoryCursor {

    private static final String VERSION = "v2";

    private MemoryCursor() {
    }

    static String encode(Namespace namespace, long sequence, MemoryId id) {
        if (sequence < 1) {
            throw new IllegalArgumentException("invalid memory cursor");
        }
        String encodedNamespace = encodeValue(NamespaceKey.identity(namespace));
        String encodedId = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(id.value().getBytes(StandardCharsets.UTF_8));
        return VERSION + "." + encodedNamespace + "." + sequence + "." + encodedId;
    }

    static Cursor decode(String encoded, Namespace namespace) {
        try {
            String[] parts = encoded == null ? new String[0] : encoded.split("\\.", -1);
            if (parts.length != 4 || !VERSION.equals(parts[0]) || parts[1].isEmpty()
                    || parts[2].isEmpty() || parts[3].isEmpty()) {
                throw new IllegalArgumentException();
            }
            String namespaceIdentity = decodeValue(parts[1]);
            long sequence = Long.parseLong(parts[2]);
            String idValue = decodeValue(parts[3]);
            MemoryId id = new MemoryId(idValue);
            if (!NamespaceKey.identity(namespace).equals(namespaceIdentity)
                    || sequence < 1 || !encode(namespace, sequence, id).equals(encoded)) {
                throw new IllegalArgumentException();
            }
            return new Cursor(sequence, id);
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("invalid memory cursor");
        }
    }

    private static String encodeValue(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeValue(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }

    record Cursor(long sequence, MemoryId id) {
    }
}
