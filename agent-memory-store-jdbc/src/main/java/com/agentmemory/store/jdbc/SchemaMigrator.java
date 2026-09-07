package com.agentmemory.store.jdbc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;
import javax.sql.DataSource;

/** Applies versioned JDBC schema migrations using a caller-provided data source. */
public final class SchemaMigrator {

    private SchemaMigrator() {
    }

    public static void migrate(DataSource dataSource, JdbcDialect dialect) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        Objects.requireNonNull(dialect, "dialect must not be null");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            createVersionTable(connection);
            for (int version = 1; version <= dialect.latestSchemaVersion(); version++) {
                if (!isApplied(connection, dialect, version)) {
                    applyMigration(connection, dialect, version);
                    recordAppliedVersion(connection, dialect, version);
                }
            }
            connection.commit();
        } catch (SQLException exception) {
            throw new IllegalStateException("Could not migrate memory persistence schema", exception);
        }
    }

    private static void createVersionTable(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY, applied_at TIMESTAMP WITH TIME ZONE NOT NULL)");
        }
    }

    private static boolean isApplied(Connection connection, JdbcDialect dialect, int version) throws SQLException {
        String sql = "SELECT 1 FROM schema_version WHERE version = " + dialect.placeholder();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, version);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    private static void applyMigration(Connection connection, JdbcDialect dialect, int version) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String schemaStatement : dialect.migrationStatements(version)) {
                statement.execute(schemaStatement);
            }
        }
    }

    private static void recordAppliedVersion(Connection connection, JdbcDialect dialect, int version) throws SQLException {
        String sql = "INSERT INTO schema_version (version, applied_at) VALUES (" + dialect.placeholder() + ", "
                + dialect.placeholder() + ")";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, version);
            statement.setObject(2, OffsetDateTime.now(ZoneOffset.UTC));
            statement.executeUpdate();
        }
    }
}
