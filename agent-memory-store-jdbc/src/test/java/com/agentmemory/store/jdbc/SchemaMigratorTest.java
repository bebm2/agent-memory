package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

class SchemaMigratorTest {

    @Test
    void migratesEachSchemaVersionOnceAndCreatesPersistenceTables() throws SQLException {
        DataSource dataSource = H2DataSourceFactory.inMemory("schema-migrator");

        SchemaMigrator.migrate(dataSource, new H2Dialect());
        SchemaMigrator.migrate(dataSource, new H2Dialect());

        assertThat(tableNames(dataSource)).containsExactlyInAnyOrder(
                "MEMORY_RECORD",
                "MEMORY_RELATION",
                "MEMORY_NAMESPACE_SEQUENCE",
                "SCHEMA_VERSION");
        assertThat(appliedVersions(dataSource)).containsExactly(1, 2);
    }

    @Test
    void retriesV1AfterFailureBeforeVersionRecording() throws SQLException {
        DataSource dataSource = H2DataSourceFactory.inMemory("schema-migrator-recovery");

        assertThatThrownBy(() -> SchemaMigrator.migrate(dataSource, failingAfterFirstV1Statement()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(appliedVersions(dataSource)).isEmpty();

        SchemaMigrator.migrate(dataSource, new H2Dialect());

        assertThat(tableNames(dataSource)).containsExactlyInAnyOrder(
                "MEMORY_RECORD",
                "MEMORY_RELATION",
                "MEMORY_NAMESPACE_SEQUENCE",
                "SCHEMA_VERSION");
        assertThat(appliedVersions(dataSource)).containsExactly(1, 2);
    }

    private JdbcDialect failingAfterFirstV1Statement() {
        H2Dialect h2 = new H2Dialect();
        List<String> statements = new ArrayList<>();
        statements.add(h2.createSchemaStatements().get(0));
        statements.add("THIS IS NOT VALID SQL");
        return new JdbcDialect() {
            @Override
            public String placeholder() {
                return h2.placeholder();
            }

            @Override
            public List<String> createSchemaStatements() {
                return statements;
            }
        };
    }

    private Set<String> tableNames(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             ResultSet tables = connection.getMetaData().getTables(null, null, "%", new String[] {"TABLE"})) {
            Set<String> names = new java.util.HashSet<>();
            while (tables.next()) {
                names.add(tables.getString("TABLE_NAME"));
            }
            return names.stream()
                    .filter(name -> name.startsWith("MEMORY_") || name.equals("SCHEMA_VERSION"))
                    .collect(java.util.stream.Collectors.toSet());
        }
    }

    private List<Integer> appliedVersions(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             ResultSet result = statement.executeQuery("select version from schema_version order by version")) {
            List<Integer> versions = new ArrayList<>();
            while (result.next()) {
                versions.add(result.getInt("version"));
            }
            return versions;
        }
    }
}
