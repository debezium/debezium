/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.function.Predicate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.binlog.gtid.GtidSet;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.relational.TableId;

/**
 * Verifies the catalog handling of {@link BinlogConnectorConnection#getAllTableIds(String)}.
 */
class BinlogConnectorConnectionTest {

    private static final String SHOW_DATABASES = "SHOW DATABASES";
    private static final String DB1_TABLES = "SHOW FULL TABLES IN `db1` where Table_Type = 'BASE TABLE'";
    private static final String DB2_TABLES = "SHOW FULL TABLES IN `db2` where Table_Type = 'BASE TABLE'";

    private Statement statement;
    private TestConnection connection;

    @BeforeEach
    void setUp() throws SQLException {
        final ConnectionConfiguration configuration = mock(ConnectionConfiguration.class);
        final Connection jdbcConnection = mock(Connection.class);
        statement = mock(Statement.class);

        when(configuration.config()).thenReturn(JdbcConfiguration.empty());
        when(configuration.factory()).thenReturn(config -> jdbcConnection);
        when(jdbcConnection.isClosed()).thenReturn(false);
        when(jdbcConnection.createStatement()).thenReturn(statement);
        when(statement.getConnection()).thenReturn(jdbcConnection);

        connection = new TestConnection(configuration);
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldReturnOnlyTheRequestedDatabaseTables() throws SQLException {
        final ResultSet tables = resultSet("orders");
        when(statement.executeQuery(DB1_TABLES)).thenReturn(tables);

        assertThat(connection.getAllTableIds("db1"))
                .containsExactly(new TableId("db1", null, "orders"));

        verify(statement).executeQuery(DB1_TABLES);
        verify(statement, never()).executeQuery(SHOW_DATABASES);
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldQuoteTheDatabaseNameAndFilterBaseTables() throws SQLException {
        final ResultSet tables = resultSet();
        when(statement.executeQuery(DB1_TABLES)).thenReturn(tables);

        connection.getAllTableIds("db1");

        verify(statement).executeQuery(DB1_TABLES);
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldReturnAnEmptySetWhenTheDatabaseHasNoBaseTables() throws SQLException {
        final ResultSet tables = resultSet();
        when(statement.executeQuery(DB1_TABLES)).thenReturn(tables);

        assertThat(connection.getAllTableIds("db1")).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldReturnEveryReadableDatabaseForNullOrBlankCatalog() throws SQLException {
        for (String catalog : new String[]{ null, "", "   " }) {
            stubAllDatabases();

            assertThat(connection.getAllTableIds(catalog))
                    .containsExactlyInAnyOrder(
                            new TableId("db1", null, "orders"),
                            new TableId("db2", null, "invoices"));
        }
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldReturnEveryReadableDatabaseFromTheNoArgMethod() throws SQLException {
        stubAllDatabases();

        assertThat(connection.getAllTableIds())
                .containsExactlyInAnyOrder(
                        new TableId("db1", null, "orders"),
                        new TableId("db2", null, "invoices"));
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldSkipAnUnreadableDatabaseOnTheAllDatabasesPath() throws SQLException {
        final ResultSet databases = resultSet("db1", "db2");
        final ResultSet db2Tables = resultSet("invoices");
        when(statement.executeQuery(SHOW_DATABASES)).thenReturn(databases);
        when(statement.executeQuery(DB1_TABLES)).thenThrow(new SQLException("Access denied"));
        when(statement.executeQuery(DB2_TABLES)).thenReturn(db2Tables);

        final BinlogConnectorConnection.TablesWithReadableDatabases result = connection.getAllTableIdsWithReadableDatabases();

        assertThat(result.getTableIds()).containsExactly(new TableId("db2", null, "invoices"));
        assertThat(result.getReadableDatabaseNames()).containsExactly("db2");
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldPropagateSqlExceptionForAnUnreadableRequestedDatabase() throws SQLException {
        when(statement.executeQuery(DB1_TABLES)).thenThrow(new SQLException("Unknown database"));

        assertThatThrownBy(() -> connection.getAllTableIds("db1"))
                .isInstanceOf(SQLException.class)
                .hasMessage("Unknown database");
    }

    @Test
    @FixFor("debezium/dbz#3066")
    void shouldNotSwallowSqlExceptionFromResultProcessing() throws SQLException {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.next()).thenReturn(true);
        when(resultSet.getString(1)).thenThrow(new SQLException("Result set failure"));
        when(statement.executeQuery(DB1_TABLES)).thenReturn(resultSet);

        assertThatThrownBy(() -> connection.getAllTableIds("db1"))
                .isInstanceOf(SQLException.class)
                .hasMessage("Result set failure");
    }

    private void stubAllDatabases() throws SQLException {
        final ResultSet databases = resultSet("db1", "db2");
        final ResultSet db1Tables = resultSet("orders");
        final ResultSet db2Tables = resultSet("invoices");
        when(statement.executeQuery(SHOW_DATABASES)).thenReturn(databases);
        when(statement.executeQuery(DB1_TABLES)).thenReturn(db1Tables);
        when(statement.executeQuery(DB2_TABLES)).thenReturn(db2Tables);
    }

    private static ResultSet resultSet(String... values) throws SQLException {
        final ResultSet resultSet = mock(ResultSet.class);
        final Boolean[] nextValues = new Boolean[values.length + 1];
        Arrays.fill(nextValues, 0, values.length, true);
        nextValues[values.length] = false;
        when(resultSet.next()).thenReturn(nextValues[0], Arrays.copyOfRange(nextValues, 1, nextValues.length));
        if (values.length > 0) {
            when(resultSet.getString(1)).thenReturn(values[0], Arrays.copyOfRange(values, 1, values.length));
        }
        return resultSet;
    }

    private static class TestConnection extends BinlogConnectorConnection {

        TestConnection(ConnectionConfiguration configuration) {
            super(configuration, mock(BinlogFieldReader.class));
        }

        @Override
        public boolean isGtidModeEnabled() {
            return false;
        }

        @Override
        public GtidSet knownGtidSet() {
            return null;
        }

        @Override
        public GtidSet subtractGtidSet(GtidSet set1, GtidSet set2) {
            return null;
        }

        @Override
        public GtidSet purgedGtidSet() {
            return null;
        }

        @Override
        public GtidSet filterGtidSet(Predicate<String> gtidSourceFilter,
                                     String offsetGtids,
                                     GtidSet availableServerGtidSet,
                                     GtidSet purgedServerGtidSet) {
            return null;
        }
    }
}
