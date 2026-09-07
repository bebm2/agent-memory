package com.agentmemory.store.jdbc;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/** H2 SQL syntax and versioned persistence schemas. */
public final class H2Dialect implements JdbcDialect {

    private static final String INITIAL_MIGRATION_RESOURCE = "/db/migration/V1__memory_persistence.sql";
    private static final String OUTBOX_MIGRATION_RESOURCE = "/db/migration/V2__outbox_persistence.sql";

    @Override
    public String placeholder() {
        return "?";
    }

    @Override
    public List<String> createSchemaStatements() {
        return migrationStatements(1);
    }

    @Override
    public int latestSchemaVersion() {
        return 2;
    }

    @Override
    public List<String> migrationStatements(int version) {
        return switch (version) {
            case 1 -> readMigrationStatements(INITIAL_MIGRATION_RESOURCE);
            case 2 -> readMigrationStatements(OUTBOX_MIGRATION_RESOURCE);
            default -> throw new IllegalArgumentException("Unsupported H2 schema migration version " + version);
        };
    }

    private List<String> readMigrationStatements(String migrationResource) {
        try (var input = H2Dialect.class.getResourceAsStream(migrationResource)) {
            if (input == null) {
                throw new IllegalStateException("Missing migration resource " + migrationResource);
            }
            String migration = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            return Arrays.stream(migration.split(";"))
                    .map(String::trim)
                    .filter(statement -> !statement.isEmpty())
                    .toList();
        } catch (IOException exception) {
            throw new UncheckedIOException("Could not read migration resource " + migrationResource, exception);
        }
    }
}
