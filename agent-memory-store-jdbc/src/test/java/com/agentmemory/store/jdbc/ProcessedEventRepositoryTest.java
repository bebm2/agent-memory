package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.agentmemory.spi.ProcessedEventRepository;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ProcessedEventRepositoryTest extends OutboxContractTest {

    private DataSource dataSource;
    private JdbcProcessedEventRepository repository;

    @BeforeEach
    void setUp() {
        dataSource = H2DataSourceFactory.inMemory("processed-event-" + System.nanoTime());
        SchemaMigrator.migrate(dataSource, new H2Dialect());
        repository = new JdbcProcessedEventRepository(dataSource, new H2Dialect());
    }

    @Override
    protected ProcessedEventRepository processedEvents() {
        return repository;
    }

    @Override
    protected JdbcMemoryTransaction transaction() {
        return JdbcMemoryTransaction.open(dataSource);
    }

    @Override
    protected ProcessedEventRow row(String consumerId, String eventId) {
        String sql = "SELECT status, result_hash, started_at, processed_at FROM processed_event "
                + "WHERE consumer_id = ? AND event_id = ?";
        try (Connection connection = dataSource.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, consumerId);
            statement.setString(2, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                ProcessedEventRow row = new ProcessedEventRow(result.getString("status"), result.getString("result_hash"),
                        Instant.parse(result.getString("started_at")), nullableInstant(result.getString("processed_at")));
                assertThat(result.next()).isFalse();
                return row;
            }
        } catch (SQLException exception) {
            throw new AssertionError("Could not read processed-event row", exception);
        }
    }

    @Test
    void beginRejectsBlankIdentityBeforeWritingALedgerRow() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThatThrownBy(() -> repository.begin(" ", "event-a", STARTED_AT, transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a")).isNull();
    }

    @Test
    void beginRejectsAMissingStartTimeBeforeWritingALedgerRow() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThatThrownBy(() -> repository.begin("projection-a", "event-a", null, transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(NullPointerException.class);
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a")).isNull();
    }

    @Test
    void markProcessedRejectsBlankResultHashBeforeChangingEvidence() {
        try (JdbcMemoryTransaction transaction = transaction()) {
            repository.begin("projection-a", "event-a", STARTED_AT, transaction).toCompletableFuture().join();
            transaction.commit().toCompletableFuture().join();
        }

        try (JdbcMemoryTransaction transaction = transaction()) {
            assertThatThrownBy(() -> repository.markProcessed("projection-a", "event-a", " ", PROCESSED_AT, transaction)
                    .toCompletableFuture().join())
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            transaction.rollback().toCompletableFuture().join();
        }

        assertThat(row("projection-a", "event-a"))
                .isEqualTo(new ProcessedEventRow("IN_PROGRESS", null, STARTED_AT, null));
    }

    private Instant nullableInstant(String value) {
        return value == null ? null : Instant.parse(value);
    }
}
