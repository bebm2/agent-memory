package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

class OutboxSchemaTest {

    @Test
    void migratesOutboxAndProcessedEventSchemaForLosslessTenantAwareDelivery() throws SQLException {
        DataSource dataSource = H2DataSourceFactory.inMemory("outbox-schema");

        SchemaMigrator.migrate(dataSource, new H2Dialect());

        assertThat(columns(dataSource, "OUTBOX_EVENT"))
                .containsEntry("EVENT_ID", Types.VARCHAR)
                .containsEntry("TENANT_ID", Types.VARCHAR)
                .containsEntry("NAMESPACE_KEY", Types.VARCHAR)
                .containsEntry("EVENT_TYPE", Types.VARCHAR)
                .containsEntry("AGGREGATE_ID", Types.VARCHAR)
                .containsEntry("AGGREGATE_VERSION", Types.BIGINT)
                .containsEntry("PAYLOAD", Types.CLOB)
                .containsEntry("PAYLOAD_HASH", Types.VARCHAR)
                .containsEntry("SOURCE_WATERMARK", Types.BIGINT)
                .containsEntry("EVENT_AT", Types.VARCHAR)
                .containsEntry("STATUS", Types.VARCHAR)
                .containsEntry("ATTEMPT_COUNT", Types.INTEGER)
                .containsEntry("AVAILABLE_AT", Types.VARCHAR)
                .containsEntry("CLAIMED_AT", Types.VARCHAR)
                .containsEntry("CLAIM_WORKER_ID", Types.VARCHAR)
                .containsEntry("CLAIM_TOKEN", Types.VARCHAR)
                .containsEntry("LEASE_EXPIRES_AT", Types.VARCHAR)
                .containsEntry("PUBLISHED_AT", Types.VARCHAR)
                .containsEntry("CREATED_AT", Types.VARCHAR)
                .containsEntry("UPDATED_AT", Types.VARCHAR);
        assertThat(primaryKeyColumns(dataSource, "OUTBOX_EVENT")).containsExactly("EVENT_ID");
        assertThat(indexColumns(dataSource, "OUTBOX_EVENT"))
                .containsEntry("IDX_OUTBOX_EVENT_CLAIM", List.of("STATUS", "AVAILABLE_AT", "EVENT_ID"))
                .containsEntry("IDX_OUTBOX_EVENT_TENANT_CLAIM", List.of("TENANT_ID", "STATUS", "AVAILABLE_AT", "EVENT_ID"));

        assertThat(columns(dataSource, "PROCESSED_EVENT"))
                .containsEntry("CONSUMER_ID", Types.VARCHAR)
                .containsEntry("EVENT_ID", Types.VARCHAR)
                .containsEntry("STATUS", Types.VARCHAR)
                .containsEntry("RESULT_HASH", Types.VARCHAR)
                .containsEntry("STARTED_AT", Types.VARCHAR)
                .containsEntry("PROCESSED_AT", Types.VARCHAR)
                .containsEntry("LEASE_WORKER_ID", Types.VARCHAR)
                .containsEntry("LEASE_TOKEN", Types.VARCHAR)
                .containsEntry("LEASE_EXPIRES_AT", Types.VARCHAR);
        assertThat(primaryKeyColumns(dataSource, "PROCESSED_EVENT"))
                .containsExactly("CONSUMER_ID", "EVENT_ID");
    }

    private Map<String, Integer> columns(DataSource dataSource, String tableName) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             ResultSet columns = connection.getMetaData().getColumns(null, null, tableName, null)) {
            Map<String, Integer> types = new HashMap<>();
            while (columns.next()) {
                types.put(columns.getString("COLUMN_NAME"), columns.getInt("DATA_TYPE"));
            }
            return types;
        }
    }

    private List<String> primaryKeyColumns(DataSource dataSource, String tableName) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             ResultSet primaryKeys = connection.getMetaData().getPrimaryKeys(null, null, tableName)) {
            Map<Short, String> columnsBySequence = new HashMap<>();
            while (primaryKeys.next()) {
                columnsBySequence.put(primaryKeys.getShort("KEY_SEQ"), primaryKeys.getString("COLUMN_NAME"));
            }
            return columnsBySequence.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(Map.Entry::getValue)
                    .toList();
        }
    }

    private Map<String, List<String>> indexColumns(DataSource dataSource, String tableName) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             ResultSet indexes = connection.getMetaData().getIndexInfo(null, null, tableName, false, false)) {
            Map<String, Map<Short, String>> columnsByIndex = new HashMap<>();
            while (indexes.next()) {
                String indexName = indexes.getString("INDEX_NAME");
                String columnName = indexes.getString("COLUMN_NAME");
                if (indexName != null && columnName != null) {
                    columnsByIndex.computeIfAbsent(indexName, unused -> new HashMap<>())
                            .put(indexes.getShort("ORDINAL_POSITION"), columnName);
                }
            }
            Map<String, List<String>> result = new HashMap<>();
            for (Map.Entry<String, Map<Short, String>> index : columnsByIndex.entrySet()) {
                result.put(index.getKey(), index.getValue().entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .map(Map.Entry::getValue)
                        .toList());
            }
            return result;
        }
    }
}
