package com.agentmemory.store.jdbc;

import java.util.List;

/** SQL details owned by a JDBC database adapter. */
public interface JdbcDialect {

    String placeholder();

    List<String> createSchemaStatements();

    default int latestSchemaVersion() {
        return 1;
    }

    default List<String> migrationStatements(int version) {
        if (version != 1) {
            return List.of();
        }
        return createSchemaStatements();
    }
}
