package com.agentmemory.store.jdbc;

import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;

final class H2DataSourceFactory {

    private H2DataSourceFactory() {
    }

    static DataSource inMemory(String databaseName) {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + databaseName + ";DB_CLOSE_DELAY=-1");
        return dataSource;
    }
}
