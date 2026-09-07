package com.agentmemory.store.jdbc;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

/** Opaque bearer token that also records the worker that acquired a claim. */
final class ClaimToken {

    private static final String VERSION = "v1";

    private ClaimToken() {
    }

    static String create(String workerId) {
        String worker = nonBlank(workerId, "workerId");
        return VERSION + "." + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(worker.getBytes(StandardCharsets.UTF_8)) + "." + UUID.randomUUID();
    }

    static String workerId(String token) {
        String value = nonBlank(token, "claimToken");
        String[] parts = value.split("\\.", -1);
        if (parts.length != 3 || !VERSION.equals(parts[0])) {
            throw new IllegalArgumentException("claimToken is not a valid worker-bound token");
        }
        try {
            String worker = new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
            UUID.fromString(parts[2]);
            return nonBlank(worker, "claimToken workerId");
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("claimToken is not a valid worker-bound token", exception);
        }
    }

    private static String nonBlank(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
