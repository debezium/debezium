/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.integration.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;

import io.debezium.connector.jdbc.JdbcKafkaSinkRecord;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.integration.AbstractJdbcSinkTest;
import io.debezium.connector.jdbc.junit.jupiter.OracleSinkDatabaseContextProvider;
import io.debezium.connector.jdbc.junit.jupiter.Sink;
import io.debezium.connector.jdbc.junit.jupiter.SinkRecordFactoryArgumentsProvider;
import io.debezium.connector.jdbc.util.SinkRecordBuilder;
import io.debezium.connector.jdbc.util.SinkRecordFactory;
import io.debezium.doc.FixFor;

/**
 * Tests binary ({@code BYTES}) values on Oracle: as the primary key (a BLOB cannot be compared in the
 * {@code MERGE ... ON} or {@code WHERE} of an upsert, update or delete, ORA-22848) and as large non-key values
 * (a RAW bind above 32767 bytes fails inside the {@code MERGE} subquery, ORA-01461).
 */
@Tag("all")
@Tag("it")
@Tag("it-oracle")
@ExtendWith(OracleSinkDatabaseContextProvider.class)
public class JdbcSinkBinaryKeyIT extends AbstractJdbcSinkTest {

    private static final byte[] KEY = new byte[]{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };

    public JdbcSinkBinaryKeyIT(Sink sink) {
        super(sink);
    }

    // ---- key in the record key (Avro-like ByteBuffer and JSON-like byte[]) ----

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordKeyByteBufferKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordKeyByteBufferKeyWithRawOnKeyField(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).rawOnKey(true).rawOnValue(true).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordKeyByteBufferKeyWithRawOnValueFieldOnly(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).rawOnValue(true).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordKeyByteArrayKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(false).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordKeyByteArrayKeyWithRawOnKeyField(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(false).rawOnKey(true).rawOnValue(true).dataSize(10, 20));
    }

    // ---- key in the record value ----

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordValueByteBufferKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_value").keyBuffer(true).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordValueByteBufferKeyWithRawOnValueField(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_value").keyBuffer(true).rawOnValue(true).dataSize(10, 20));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testRecordValueByteArrayKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_value").keyBuffer(false).dataSize(10, 20));
    }

    // ---- BLOB values together with a binary key ----

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testByteBufferValueJustBelowRawBindLimitWithByteBufferKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).dataSize(2001, 32767));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testByteBufferValueAboveRawBindLimitWithByteBufferKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).dataSize(32768, 100_000));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testByteArrayValueAboveRawBindLimitWithByteArrayKey(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(false).dataSize(40_000, 100_000));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testLargeByteBufferValueAboveRawBindLimitInRecordValueMode(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_value").keyBuffer(true).dataSize(40_000, 100_000));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testEmptyAndSmallValues(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).dataSize(0, 1));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testNullValueStaysNull(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).dataSize(-1, 5));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testEmptyByteArrayValueStaysEmpty(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(false).dataSize(0, 0));
    }

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testEmptyKeyFailsTheSink(SinkRecordFactory factory) throws Exception {
        run(factory, new Scenario("record_key").keyBuffer(true).emptyKey(true).dataSize(10, 20));
    }

    // ---- DDL created by the sink ----

    @ParameterizedTest
    @ArgumentsSource(SinkRecordFactoryArgumentsProvider.class)
    @FixFor("debezium/dbz#3334")
    public void testSchemaEvolutionCreatesRawKeyColumnWhenRawIsPropagated(SinkRecordFactory factory) throws Exception {
        final Scenario scenario = new Scenario("record_key").keyBuffer(true).rawOnKey(true).rawOnValue(true).dataSize(10, 20)
                .createTable(false).schemaEvolution("basic");
        run(factory, scenario);
        getSink().assertColumn(scenario.table, "id", "RAW", 16);
        getSink().assertColumn(scenario.table, "data", "BLOB");
    }

    private void run(SinkRecordFactory factory, Scenario s) throws Exception {
        final Map<String, String> properties = getDefaultSinkConfig();
        properties.put(JdbcSinkConnectorConfig.SCHEMA_EVOLUTION, s.schemaEvolution);
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, s.pkMode);
        if ("record_value".equals(s.pkMode)) {
            properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_FIELDS, "id");
        }
        properties.put(JdbcSinkConnectorConfig.INSERT_MODE, JdbcSinkConnectorConfig.InsertMode.UPSERT.getValue());
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        // Fail fast: a failed statement must fail the test at once instead of being retried
        properties.put(JdbcSinkConnectorConfig.FLUSH_MAX_RETRIES, "0");
        // Flat records have no "before" image, a delete is only expressible by a tombstone with a record key
        final boolean canDelete = !("record_value".equals(s.pkMode) && factory.isFlattened());
        if (!canDelete) {
            properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "false");
        }
        startSinkConnector(properties);
        assertSinkConnectorIsRunning();

        final String tableName = randomTableName();
        final String topicName = topicName("server1", "schema", tableName);
        final JdbcSinkConnectorConfig config = getConfig(properties);

        final byte[] data1 = data(s.size1, 1);
        final byte[] data2 = data(s.size2, 2);

        final JdbcKafkaSinkRecord insert = record(SinkRecordBuilder.create(config), factory, s, topicName, 1, null, "insert", data1);
        s.table = destinationTableName(insert);
        if (s.createTable) {
            getSink().execute(String.format("CREATE TABLE %s (id raw(16) not null, name varchar2(50), data blob, primary key(id))", s.table));
        }

        if (s.emptyKey) {
            // An empty RAW is NULL in Oracle, so an empty key cannot be stored; the record must fail and not be silently dropped
            assertThatThrownBy(() -> consume(insert)).isInstanceOf(RuntimeException.class);
            return;
        }

        // insert (MERGE, not matched)
        consume(insert);
        assertRow(s, "insert", data1);

        // update (MERGE, matched)
        consume(record(SinkRecordBuilder.update(config), factory, s, topicName, 2, "insert", "update", data2));
        assertRow(s, "update", data2);

        // the same key again, a replay of the update
        consume(record(SinkRecordBuilder.update(config), factory, s, topicName, 3, "insert", "update", data2));
        assertRow(s, "update", data2);

        // delete (DELETE ... WHERE key = ?)
        if (canDelete) {
            consume(record(SinkRecordBuilder.delete(config), factory, s, topicName, 4, "update", null, data2));
            assertThat(count(s.table)).isZero();
        }
    }

    private JdbcKafkaSinkRecord record(SinkRecordBuilder.SinkRecordTypeBuilder builder, SinkRecordFactory factory, Scenario s, String topicName, int offset,
                                       String beforeName, String afterName, byte[] data) {
        final Schema keyFieldSchema = bytesSchema(s.rawOnKey);
        final Schema valueIdSchema = bytesSchema(s.rawOnValue);
        final Schema keySchema = SchemaBuilder.struct().field("id", keyFieldSchema).build();
        final Schema valueSchema = SchemaBuilder.struct()
                .field("id", valueIdSchema)
                .field("name", Schema.OPTIONAL_STRING_SCHEMA)
                .field("data", Schema.OPTIONAL_BYTES_SCHEMA)
                .build();

        builder.flat(factory.isFlattened())
                .name("prefix")
                .topic(topicName)
                .offset(offset)
                .partition(0)
                .keySchema(keySchema)
                .recordSchema(valueSchema)
                .sourceSchema(factory.basicSourceSchema())
                .source("ts_ms", (int) java.time.Instant.now().getEpochSecond())
                .key("id", id(s));
        if (beforeName != null) {
            builder.before("id", id(s)).before("name", beforeName).before("data", wrap(s, data));
        }
        if (afterName != null) {
            builder.after("id", id(s)).after("name", afterName).after("data", wrap(s, data));
        }
        return builder.build();
    }

    private static Object wrap(Scenario s, byte[] data) {
        return data == null || !s.keyBuffer ? data : ByteBuffer.wrap(data);
    }

    private static Schema bytesSchema(boolean raw) {
        final SchemaBuilder builder = SchemaBuilder.bytes();
        if (raw) {
            builder.parameter("__debezium.source.column.type", "RAW").parameter("__debezium.source.column.length", "16");
        }
        return builder.build();
    }

    private static Object id(Scenario s) {
        if (s.emptyKey) {
            return s.keyBuffer ? ByteBuffer.allocate(0) : new byte[0];
        }
        return s.keyBuffer ? ByteBuffer.wrap(KEY.clone()) : KEY.clone();
    }

    private static byte[] data(int size, int seed) {
        if (size < 0) {
            return null;
        }
        final byte[] value = new byte[size];
        for (int i = 0; i < size; i++) {
            value[i] = (byte) (i * 31 + seed);
        }
        return value;
    }

    private void assertRow(Scenario s, String expectedName, byte[] expectedData) throws Exception {
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT id, name, data FROM " + s.table);
                ResultSet rs = statement.executeQuery()) {
            assertThat(rs.next()).as("row in %s", s.table).isTrue();
            assertThat(rs.getBytes(1)).isEqualTo(KEY);
            assertThat(rs.getString(2)).isEqualTo(expectedName);
            final byte[] actual = rs.getBytes(3);
            final String description = "expected " + describe(expectedData) + ", actual " + describe(actual);
            if (expectedData == null) {
                assertThat(actual).as(description).isNull();
            }
            else {
                // An empty value must stay an empty LOB, it must not turn into NULL
                assertThat(actual).as(description).isNotNull();
                assertThat(actual).as(description).isEqualTo(expectedData);
            }
            assertThat(rs.next()).as("single row").isFalse();
        }
    }

    private static String describe(byte[] value) throws Exception {
        if (value == null) {
            return "NULL";
        }
        final byte[] digest = java.security.MessageDigest.getInstance("SHA-256").digest(value);
        return value.length + " bytes, sha256=" + java.util.HexFormat.of().formatHex(digest).substring(0, 16);
    }

    private int count(String table) throws Exception {
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM " + table);
                ResultSet rs = statement.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static final class Scenario {
        private final String pkMode;
        private boolean keyBuffer = true;
        private boolean emptyKey;
        private boolean rawOnKey;
        private boolean rawOnValue;
        private int size1;
        private int size2;
        private boolean createTable = true;
        private String schemaEvolution = JdbcSinkConnectorConfig.SchemaEvolutionMode.NONE.getValue();
        private String table;

        private Scenario(String pkMode) {
            this.pkMode = pkMode;
        }

        private Scenario keyBuffer(boolean value) {
            this.keyBuffer = value;
            return this;
        }

        private Scenario emptyKey(boolean value) {
            this.emptyKey = value;
            return this;
        }

        private Scenario rawOnKey(boolean value) {
            this.rawOnKey = value;
            return this;
        }

        private Scenario rawOnValue(boolean value) {
            this.rawOnValue = value;
            return this;
        }

        private Scenario dataSize(int first, int second) {
            this.size1 = first;
            this.size2 = second;
            return this;
        }

        private Scenario createTable(boolean value) {
            this.createTable = value;
            return this;
        }

        private Scenario schemaEvolution(String value) {
            this.schemaEvolution = value;
            return this;
        }
    }
}
