/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.integration.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntFunction;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;

import io.debezium.connector.jdbc.JdbcKafkaSinkRecord;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig.InsertMode;
import io.debezium.connector.jdbc.integration.AbstractJdbcSinkTest;
import io.debezium.connector.jdbc.junit.jupiter.OracleSinkDatabaseContextProvider;
import io.debezium.connector.jdbc.junit.jupiter.Sink;
import io.debezium.connector.jdbc.junit.jupiter.SinkRecordFactoryArgumentsProvider;
import io.debezium.connector.jdbc.util.SinkRecordBuilder;
import io.debezium.connector.jdbc.util.SinkRecordFactory;
import io.debezium.doc.FixFor;
import io.debezium.time.Timestamp;
import io.debezium.time.ZonedTimestamp;

/**
 * Tests upserts, updates and deletes on Oracle tables whose primary key contains a {@code DATE} or a
 * {@code TIMESTAMP WITH LOCAL TIME ZONE} column. The statements must change the right rows and find them with a
 * unique scan of the primary key index, instead of converting the key column and reading the whole table.
 * <p>
 * The plans are read from {@code V$SQL_PLAN}. The user of the sink has no access to that view, so they are read
 * with the {@code c##dbzuser} user of the test database, which has {@code SELECT ANY DICTIONARY}.
 */
@Tag("all")
@Tag("it")
@Tag("it-oracle")
@ExtendWith(OracleSinkDatabaseContextProvider.class)
public class JdbcSinkTemporalKeyIT extends AbstractJdbcSinkTest {

    private static final String PLAN_USER = "c##dbzuser";
    private static final String PLAN_PASSWORD = "dbz";

    // Enough rows for the optimizer to prefer the index over a full scan whenever the index can be used
    private static final int ROWS = 10_000;

    private static final int UPDATED_ROW = 10;
    private static final int DELETED_ROW = 20;
    private static final int INSERTED_ROW = ROWS + 1;

    private static final Instant BASE = Instant.parse("2000-01-01T00:00:00Z");

    public JdbcSinkTemporalKeyIT(Sink sink) {
        super(sink);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testDateKeyUsesPrimaryKeyIndex(SinkRecordFactory factory) throws Exception {
        run(factory, InsertMode.UPSERT, "DATE", false, Timestamp.schema(), n -> key(n).toEpochMilli(), JdbcSinkTemporalKeyIT::dateOf);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testDateAndNumberKeyUsesPrimaryKeyIndex(SinkRecordFactory factory) throws Exception {
        run(factory, InsertMode.UPSERT, "DATE", true, Timestamp.schema(), n -> key(n).toEpochMilli(), JdbcSinkTemporalKeyIT::dateOf);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testLocalTimeZoneKeyUsesPrimaryKeyIndex(SinkRecordFactory factory) throws Exception {
        run(factory, InsertMode.UPSERT, "TIMESTAMP(6) WITH LOCAL TIME ZONE", false, ZonedTimestamp.schema(), n -> key(n).toString(),
                row -> "FROM_TZ(CAST(" + dateOf(row) + " AS TIMESTAMP), 'UTC')");
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testUpdateModeWithDateKeyUsesPrimaryKeyIndex(SinkRecordFactory factory) throws Exception {
        run(factory, InsertMode.UPDATE, "DATE", false, Timestamp.schema(), n -> key(n).toEpochMilli(), JdbcSinkTemporalKeyIT::dateOf);
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testUpdateModeWithLocalTimeZoneKeyUsesPrimaryKeyIndex(SinkRecordFactory factory) throws Exception {
        run(factory, InsertMode.UPDATE, "TIMESTAMP(6) WITH LOCAL TIME ZONE", false, ZonedTimestamp.schema(), n -> key(n).toString(),
                row -> "FROM_TZ(CAST(" + dateOf(row) + " AS TIMESTAMP), 'UTC')");
    }

    /**
     * A {@code DATE} column can't store the fraction of a second of a key. The value must be cast to {@code DATE} to
     * find the row that was written for the same key before. Without the cast the {@code MERGE} doesn't find the row,
     * tries to insert it again and fails with ORA-00001.
     */
    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testUpsertOfDateKeyWithFractionOfSecondFindsItsRow(SinkRecordFactory factory) throws Exception {
        final Map<String, String> properties = startSink(InsertMode.UPSERT);
        final JdbcSinkConnectorConfig config = getConfig(properties);
        final String topicName = topicName("server1", "schema", randomTableName());
        final long key = key(INSERTED_ROW).toEpochMilli() + 600;

        final JdbcKafkaSinkRecord first = record(factory, config, topicName, false, Timestamp.schema(), key, "first", 1);
        final String table = destinationTableName(first);
        createTable(table, (table + "_PK").toUpperCase(), "DATE", false, JdbcSinkTemporalKeyIT::dateOf);

        consume(first);
        consume(record(factory, config, topicName, false, Timestamp.schema(), key, "second", 2));

        // The fraction is cut off. Rounding would move the key to the next second.
        assertThat(values(table, dateOf(String.valueOf(INSERTED_ROW)))).containsExactly("second");
        assertThat(count(table)).isEqualTo(ROWS + 1);
    }

    /**
     * The same as for {@code DATE}, but Oracle rounds the key to the precision of the column.
     */
    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testUpsertOfLocalTimeZoneKeyWithFractionOfSecondFindsItsRow(SinkRecordFactory factory) throws Exception {
        final Map<String, String> properties = startSink(InsertMode.UPSERT);
        final JdbcSinkConnectorConfig config = getConfig(properties);
        final String topicName = topicName("server1", "schema", randomTableName());
        final String key = key(INSERTED_ROW).plusMillis(600).toString();
        final Function<String, String> keySql = row -> "FROM_TZ(CAST(" + dateOf(row) + " AS TIMESTAMP), 'UTC')";

        final JdbcKafkaSinkRecord first = record(factory, config, topicName, false, ZonedTimestamp.schema(), key, "first", 1);
        final String table = destinationTableName(first);
        createTable(table, (table + "_PK").toUpperCase(), "TIMESTAMP(0) WITH LOCAL TIME ZONE", false, keySql);

        consume(first);
        consume(record(factory, config, topicName, false, ZonedTimestamp.schema(), key, "second", 2));

        assertThat(values(table, keySql.apply(String.valueOf(INSERTED_ROW)) + " + INTERVAL '1' SECOND")).containsExactly("second");
        assertThat(count(table)).isEqualTo(ROWS + 1);
    }

    /**
     * In update mode a key that doesn't match any row is not an error, so without the cast to {@code DATE} the update
     * and the delete would be lost without a message.
     */
    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testUpdateModeWithFractionOfSecondInDateKeyFindsItsRow(SinkRecordFactory factory) throws Exception {
        final Map<String, String> properties = startSink(InsertMode.UPDATE);
        final JdbcSinkConnectorConfig config = getConfig(properties);
        final String topicName = topicName("server1", "schema", randomTableName());

        final JdbcKafkaSinkRecord update = record(factory, config, topicName, false, Timestamp.schema(),
                key(UPDATED_ROW).toEpochMilli() + 600, "updated", 1);
        final String table = destinationTableName(update);
        createTable(table, (table + "_PK").toUpperCase(), "DATE", false, JdbcSinkTemporalKeyIT::dateOf);

        consume(update);
        consume(deleteRecord(factory, config, topicName, false, Timestamp.schema(), key(DELETED_ROW).toEpochMilli() + 600, 2));

        assertThat(values(table, dateOf(String.valueOf(UPDATED_ROW)))).containsExactly("updated");
        assertThat(values(table, dateOf(String.valueOf(DELETED_ROW)))).isEmpty();
        assertThat(count(table)).isEqualTo(ROWS - 1);
    }

    /**
     * Keys that differ only in the fraction of a second are the same key in a {@code DATE} column. The events of both
     * keys change the same row, and the last one wins.
     */
    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3396")
    public void testDateKeysWithinSameSecondShareOneRow(SinkRecordFactory factory) throws Exception {
        final Map<String, String> properties = startSink(InsertMode.UPSERT);
        final JdbcSinkConnectorConfig config = getConfig(properties);
        final String topicName = topicName("server1", "schema", randomTableName());
        final long key = key(INSERTED_ROW).toEpochMilli();

        final JdbcKafkaSinkRecord first = record(factory, config, topicName, false, Timestamp.schema(), key + 100, "first", 1);
        final String table = destinationTableName(first);
        createTable(table, (table + "_PK").toUpperCase(), "DATE", false, JdbcSinkTemporalKeyIT::dateOf);

        consume(first);
        consume(record(factory, config, topicName, false, Timestamp.schema(), key + 900, "second", 2));

        assertThat(values(table, dateOf(String.valueOf(INSERTED_ROW)))).containsExactly("second");
        assertThat(count(table)).isEqualTo(ROWS + 1);

        // The delete of the first key removes the row that the second key has written
        consume(deleteRecord(factory, config, topicName, false, Timestamp.schema(), key + 100, 3));

        assertThat(count(table)).isEqualTo(ROWS);
    }

    /**
     * @param insertMode the insert mode of the sink
     * @param keyType the Oracle type of the first key column
     * @param composite whether the primary key has a second, numeric column
     * @param keySchema the schema of the first key field
     * @param keyValue the value of the first key field of the given row
     * @param keySql the SQL expression of the first key column, given the row number as a SQL expression
     */
    private void run(SinkRecordFactory factory, InsertMode insertMode, String keyType, boolean composite, Schema keySchema,
                     IntFunction<Object> keyValue, Function<String, String> keySql)
            throws Exception {
        final Map<String, String> properties = startSink(insertMode);

        final String topicName = topicName("server1", "schema", randomTableName());
        final JdbcSinkConnectorConfig config = getConfig(properties);
        final JdbcKafkaSinkRecord update = record(factory, config, topicName, composite, keySchema, keyValue.apply(UPDATED_ROW), "updated", 1);
        final String table = destinationTableName(update);
        final String index = (table + "_PK").toUpperCase();

        createTable(table, index, keyType, composite, keySql);

        consume(update);
        consume(record(factory, config, topicName, composite, keySchema, keyValue.apply(INSERTED_ROW), "inserted", 2));
        consume(deleteRecord(factory, config, topicName, composite, keySchema, keyValue.apply(DELETED_ROW), 3));

        final boolean upsert = insertMode == InsertMode.UPSERT;
        assertThat(values(table, keySql.apply(String.valueOf(UPDATED_ROW)))).containsExactly("updated");
        assertThat(values(table, keySql.apply(String.valueOf(INSERTED_ROW)))).isEqualTo(upsert ? List.of("inserted") : List.of());
        assertThat(values(table, keySql.apply(String.valueOf(DELETED_ROW)))).isEmpty();
        // One row was deleted, and only an upsert adds the missing row, so no row was added for the existing key
        assertThat(count(table)).isEqualTo(upsert ? ROWS : ROWS - 1);

        assertUniqueIndexScan(upsert ? "MERGE" : "UPDATE", table, index);
        assertUniqueIndexScan("DELETE", table, index);
    }

    private Map<String, String> startSink(InsertMode insertMode) {
        final Map<String, String> properties = getDefaultSinkConfig();
        properties.put(JdbcSinkConnectorConfig.SCHEMA_EVOLUTION, JdbcSinkConnectorConfig.SchemaEvolutionMode.NONE.getValue());
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, JdbcSinkConnectorConfig.PrimaryKeyMode.RECORD_KEY.getValue());
        properties.put(JdbcSinkConnectorConfig.INSERT_MODE, insertMode.getValue());
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        properties.put(JdbcSinkConnectorConfig.FLUSH_MAX_RETRIES, "0");
        startSinkConnector(properties);
        assertSinkConnectorIsRunning();
        return properties;
    }

    private void createTable(String table, String index, String keyType, boolean composite, Function<String, String> keySql) throws SQLException {
        getSink().execute(String.format("CREATE TABLE %s (k %s not null, %sv varchar2(20), constraint %s primary key (k%s))",
                table, keyType, composite ? "n number(9,0) not null, " : "", index, composite ? ", n" : ""));

        // LEVEL is the row number, so each row has the key that the records use for that row number
        getSink().execute(String.format("INSERT INTO %s SELECT %s, %s'old' FROM dual CONNECT BY LEVEL <= %d",
                table, keySql.apply("LEVEL"), composite ? "1, " : "", ROWS));

        getSink().execute(String.format("BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '%s', cascade => TRUE); END;", table.toUpperCase()));
    }

    private static Instant key(int row) {
        return BASE.plusSeconds(row * 60L);
    }

    private static String dateOf(String row) {
        return "(DATE '2000-01-01' + NUMTODSINTERVAL(" + row + ", 'MINUTE'))";
    }

    private JdbcKafkaSinkRecord record(SinkRecordFactory factory, JdbcSinkConnectorConfig config, String topicName, boolean composite,
                                       Schema keySchema, Object keyValue, String value, int offset) {
        final SinkRecordBuilder.SinkRecordTypeBuilder builder = builder(SinkRecordBuilder.create(config), factory, topicName, composite, keySchema, offset)
                .key("k", keyValue)
                .after("k", keyValue)
                .after("v", value);
        if (composite) {
            builder.key("n", 1).after("n", 1);
        }
        return builder.build();
    }

    private JdbcKafkaSinkRecord deleteRecord(SinkRecordFactory factory, JdbcSinkConnectorConfig config, String topicName, boolean composite,
                                             Schema keySchema, Object keyValue, int offset) {
        final SinkRecordBuilder.SinkRecordTypeBuilder builder = builder(SinkRecordBuilder.delete(config), factory, topicName, composite, keySchema, offset)
                .key("k", keyValue)
                .before("k", keyValue)
                .before("v", "old");
        if (composite) {
            builder.key("n", 1).before("n", 1);
        }
        return builder.build();
    }

    private SinkRecordBuilder.SinkRecordTypeBuilder builder(SinkRecordBuilder.SinkRecordTypeBuilder builder, SinkRecordFactory factory, String topicName,
                                                            boolean composite, Schema keySchema, int offset) {
        final SchemaBuilder key = SchemaBuilder.struct().field("k", keySchema);
        final SchemaBuilder value = SchemaBuilder.struct().field("k", keySchema);
        if (composite) {
            key.field("n", Schema.INT32_SCHEMA);
            value.field("n", Schema.INT32_SCHEMA);
        }
        value.field("v", Schema.OPTIONAL_STRING_SCHEMA);

        return builder.flat(factory.isFlattened())
                .name("prefix")
                .topic(topicName)
                .offset(offset)
                .partition(0)
                .keySchema(key.build())
                .recordSchema(value.build())
                .sourceSchema(factory.basicSourceSchema())
                .source("ts_ms", (int) Instant.now().getEpochSecond());
    }

    private List<String> values(String table, String keyExpression) throws SQLException {
        final List<String> values = new ArrayList<>();
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT v FROM " + table + " WHERE k = " + keyExpression);
                ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }

    private int count(String table) throws SQLException {
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM " + table);
                ResultSet rs = statement.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private void assertUniqueIndexScan(String verb, String table, String index) throws SQLException {
        final String sql = "SELECT p.operation || ' ' || p.options || ' ' || p.object_name FROM v$sql s "
                + "JOIN v$sql_plan p ON p.sql_id = s.sql_id AND p.child_number = s.child_number "
                + "WHERE s.parsing_schema_name = ? AND UPPER(s.sql_text) LIKE ? ORDER BY s.sql_id, s.child_number, p.id";

        final List<String> plan = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(getSink().getJdbcUrl(), PLAN_USER, PLAN_PASSWORD);
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, getSink().getUsername().toUpperCase());
            statement.setString(2, verb + "%" + table.toUpperCase() + "%");

            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    plan.add(rs.getString(1).trim());
                }
            }
        }

        assertThat(plan).as("plan of the %s on %s in V$SQL_PLAN", verb, table).isNotEmpty();
        assertThat(plan).as("plan of the %s on %s", verb, table)
                .contains("INDEX UNIQUE SCAN " + index)
                .noneMatch(line -> line.startsWith("TABLE ACCESS FULL " + table.toUpperCase()));
    }
}
