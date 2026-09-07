package com.agentmemory.store.jdbc;

import com.agentmemory.api.Namespace;
import java.util.Objects;

/** Lossless canonical namespace encoding used for persistence keys and cursors. */
final class NamespaceKey {

    private NamespaceKey() {
    }

    static String value(Namespace namespace) {
        Namespace checked = Objects.requireNonNull(namespace, "namespace must not be null");
        return String.join("|", part(checked.subjectId()), part(checked.agentId()),
                part(checked.agentGroupId()), part(checked.sessionId()));
    }

    static String identity(Namespace namespace) {
        Namespace checked = Objects.requireNonNull(namespace, "namespace must not be null");
        return part(checked.tenantId()) + "|" + value(checked);
    }

    private static String part(String value) {
        return value == null ? "-1:" : value.length() + ":" + value;
    }
}
