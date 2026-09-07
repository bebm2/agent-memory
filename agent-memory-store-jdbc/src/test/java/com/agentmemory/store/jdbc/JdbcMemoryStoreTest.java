package com.agentmemory.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.Namespace;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.CompletionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

class JdbcMemoryStoreTest {

    @Test
    void preservesRollbackAndCloseFailuresWhenUnwrappingAnOperationFailure() {
        DataSource dataSource = cleanupFailingDataSource(
                H2DataSourceFactory.inMemory("jdbc-memory-store-cleanup-" + System.nanoTime()));
        JdbcMemoryStore store = new JdbcMemoryStore(dataSource, new H2Dialect());

        Throwable thrown = catchThrowable(() -> store.get(new MemoryId("missing"),
                new Namespace("tenant-a", "subject-a", null, null, null)).toCompletableFuture().join());

        assertThat(thrown).isInstanceOf(CompletionException.class).hasCauseInstanceOf(JdbcMemoryStoreException.class);
        Throwable operationFailure = thrown.getCause();
        assertThat(operationFailure).isInstanceOfSatisfying(JdbcMemoryStoreException.class, failure ->
                assertThat(failure).hasMessage("Could not read memory record").hasCauseInstanceOf(SQLException.class));
        assertThat(operationFailure.getSuppressed()).singleElement().satisfies(rollbackFailure -> {
            assertThat(rollbackFailure).isInstanceOfSatisfying(JdbcMemoryStoreException.class, failure ->
                    assertThat(failure).hasMessage("Could not roll back JDBC memory transaction")
                            .hasRootCauseMessage("simulated rollback failure"));
            assertThat(rollbackFailure.getSuppressed()).singleElement()
                    .isInstanceOfSatisfying(JdbcMemoryStoreException.class, failure ->
                            assertThat(failure).hasMessage("Could not close JDBC memory transaction")
                                    .hasRootCauseMessage("simulated close failure"));
        });
    }

    private DataSource cleanupFailingDataSource(DataSource delegate) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, arguments) -> {
                    Object result = invoke(method, delegate, arguments);
                    if (!(result instanceof Connection connection)) {
                        return result;
                    }
                    return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class}, (connectionProxy, connectionMethod, connectionArguments) -> {
                                if (connectionMethod.getName().equals("rollback")) {
                                    throw new SQLException("simulated rollback failure");
                                }
                                if (connectionMethod.getName().equals("close")) {
                                    invoke(connectionMethod, connection, connectionArguments);
                                    throw new SQLException("simulated close failure");
                                }
                                return invoke(connectionMethod, connection, connectionArguments);
                            });
                });
    }

    private Object invoke(java.lang.reflect.Method method, Object target, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }
}
