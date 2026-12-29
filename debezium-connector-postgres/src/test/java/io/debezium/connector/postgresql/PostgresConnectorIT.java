/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql;

import static io.debezium.connector.postgresql.TestHelper.PK_FIELD;
import static io.debezium.connector.postgresql.TestHelper.getDefaultReplicationSlot;
import static io.debezium.connector.postgresql.TestHelper.topicName;
import static io.debezium.junit.EqualityCheck.LESS_THAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.StringReader;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import javax.management.InstanceNotFoundException;

import org.apache.commons.lang3.RandomStringUtils;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;
import org.postgresql.util.PSQLState;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.bean.StandardBeanNames;
import io.debezium.bean.spi.BeanRegistry;
import io.debezium.bean.spi.BeanRegistryAware;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.CommonConnectorConfig.SnapshotQueryMode;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.postgresql.PostgresConnectorConfig.LogicalDecoder;
import io.debezium.connector.postgresql.PostgresConnectorConfig.LsnFlushMode;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.connector.postgresql.connection.AbstractMessageDecoder;
import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.PostgresReplicationConnection;
import io.debezium.connector.postgresql.connection.ReplicaIdentityInfo;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.connector.postgresql.connection.pgoutput.PgOutputMessageDecoder;
import io.debezium.connector.postgresql.junit.PostgresDatabaseVersionResolver;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIs;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIsNot;
import io.debezium.connector.postgresql.spi.SlotState;
import io.debezium.converters.CloudEventsConverterTest;
import io.debezium.data.Envelope;
import io.debezium.data.VerifyRecord;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.embedded.util.MetricsHelper;
import io.debezium.engine.DebeziumEngine;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.junit.EqualityCheck;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.junit.SkipWhenKafkaVersion;
import io.debezium.junit.SkipWhenKafkaVersion.KafkaVersion;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.txmetadata.TransactionStructMaker;
import io.debezium.processors.spi.PostProcessor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.RelationalSnapshotChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.schema.DatabaseSchema;
import io.debezium.util.Strings;

import ch.qos.logback.classic.Level;

/**
 * Integration test for {@link PostgresConnector} using an {@link io.debezium.engine.DebeziumEngine}
 *
 * @author Horia Chiorean (hchiorea@redhat.com)
 */
public class PostgresConnectorIT extends AbstractAsyncEngineConnectorTest {

    /*
     * Specific tests that need to extend the initial DDL set should do it in a form of
     * TestHelper.execute(SETUP_TABLES_STMT + ADDITIONAL_STATEMENTS)
     */
    private static final String INSERT_STMT = "INSERT INTO s1.a (aa) VALUES (1);" +
            "INSERT INTO s2.a (aa) VALUES (1);";
    private static final String CREATE_TABLES_STMT = "DROP SCHEMA IF EXISTS s1 CASCADE;" +
            "DROP SCHEMA IF EXISTS s2 CASCADE;" +
            "CREATE SCHEMA s1; " +
            "CREATE SCHEMA s2; " +
            "CREATE TABLE s1.a (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
            "CREATE TABLE s2.a (pk SERIAL, aa integer, bb varchar(20), PRIMARY KEY(pk));";
    private static final String SETUP_TABLES_STMT = CREATE_TABLES_STMT + INSERT_STMT;
    private PostgresConnector connector;

    @BeforeAll
    static void beforeClass() throws SQLException {
        TestHelper.dropAllSchemas();
    }

    @BeforeEach
    void before() {
        initializeConnectorTestFramework();
    }

    @AfterEach
    void after() {
        stopConnector();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
        TestHelper.resetWalSenderTimeout();
    }

    @Test
    void shouldValidateConnectorConfigDef() {
        connector = new PostgresConnector();
        ConfigDef configDef = connector.config();
        assertThat(configDef).isNotNull();
        PostgresConnectorConfig.ALL_FIELDS.forEach(this::validateFieldDef);
    }

    @Test
    void shouldNotStartWithInvalidConfiguration() throws Exception {
        // use an empty configuration which should be invalid because of the lack of DB connection details
        Configuration config = Configuration.create().build();

        // we expect the engine will log at least one error, so preface it ...
        logger.info("Attempting to start the connector with an INVALID configuration, so MULTIPLE error messages & one exceptions will appear in the log");
        start(PostgresConnector.class, config, (success, msg, error) -> {
            assertThat(success).isFalse();
            assertThat(error).isNotNull();
        });
        assertConnectorNotRunning();
    }

    @Test
    void shouldValidateMinimalConfiguration() throws Exception {
        Configuration config = TestHelper.defaultConfig().build();
        Config validateConfig = new PostgresConnector().validate(config.asMap());
        validateConfig.configValues().forEach(configValue -> assertTrue(configValue.errorMessages().isEmpty(),
                "Unexpected error for: " + configValue.name()));
    }

    @Test
    @FixFor("debezium/dbz#2924")
    void shouldNotOpenBeanRegistryConnectionWhenNotUsed() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        BeanConnectionCapturingPostProcessor.connection = null;
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.CUSTOM_POST_PROCESSORS, "capturing")
                .with("post.processors.capturing.type", BeanConnectionCapturingPostProcessor.class.getName())
                .build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        final PostgresConnection connection = BeanConnectionCapturingPostProcessor.connection;
        assertThat(connection).isNotNull();
        assertThat(connection.isConnected()).isFalse();
    }

    @Test
    void shouldNotStartWithInvalidSlotConfigAndUserRoles() throws Exception {
        // Start with a clean slate and create database objects
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute("CREATE USER badboy WITH PASSWORD 'failing';", "GRANT ALL PRIVILEGES ON DATABASE postgres TO badboy;");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .build();

        start(PostgresConnector.class, config);
        waitForStreamingRunning();

        Configuration failingConfig = TestHelper.defaultConfig()
                .with("name", "failingPGConnector")
                .with(PostgresConnectorConfig.DATABASE_CONFIG_PREFIX + JdbcConfiguration.USER, "badboy")
                .with(PostgresConnectorConfig.DATABASE_CONFIG_PREFIX + JdbcConfiguration.PASSWORD, "failing")
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .build();
        List<ConfigValue> validatedConfig = new PostgresConnector().validate(failingConfig.asMap()).configValues();

        final List<String> invalidProperties = Collections.singletonList("database.user");
        validatedConfig.forEach(
                configValue -> {
                    if (!invalidProperties.contains(configValue.name())) {
                        assertTrue(configValue.errorMessages().isEmpty(), "Unexpected error for \"" + configValue.name() + "\": " + configValue.errorMessages());
                    }
                });
    }

    @Test
    void shouldValidateConfiguration() throws Exception {
        // use an empty configuration which should be invalid because of the lack of DB connection details
        Configuration config = Configuration.create().build();
        PostgresConnector connector = new PostgresConnector();
        Config validatedConfig = connector.validate(config.asMap());
        // validate that the required fields have errors
        assertConfigurationErrors(validatedConfig, PostgresConnectorConfig.HOSTNAME, 1);
        assertConfigurationErrors(validatedConfig, PostgresConnectorConfig.USER, 1);
        assertConfigurationErrors(validatedConfig, PostgresConnectorConfig.DATABASE_NAME, 1);
        assertConfigurationErrors(validatedConfig, CommonConnectorConfig.TOPIC_PREFIX, 1);

        // validate the non required fields
        validateConfigField(validatedConfig, PostgresConnectorConfig.PLUGIN_NAME, LogicalDecoder.DECODERBUFS.getValue());
        validateConfigField(validatedConfig, PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME);
        validateConfigField(validatedConfig, PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        validateConfigField(validatedConfig, PostgresConnectorConfig.PORT, PostgresConnectorConfig.DEFAULT_PORT);
        validateConfigField(validatedConfig, PostgresConnectorConfig.MAX_QUEUE_SIZE, PostgresConnectorConfig.DEFAULT_MAX_QUEUE_SIZE);
        validateConfigField(validatedConfig, PostgresConnectorConfig.MAX_BATCH_SIZE, PostgresConnectorConfig.DEFAULT_MAX_BATCH_SIZE);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SNAPSHOT_FETCH_SIZE, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.POLL_INTERVAL_MS, PostgresConnectorConfig.DEFAULT_POLL_INTERVAL_MILLIS);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_MODE, PostgresConnectorConfig.SecureConnectionMode.PREFER);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_CLIENT_CERT, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_CLIENT_KEY, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_CLIENT_KEY_PASSWORD, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_ROOT_CERT, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SCHEMA_EXCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.TABLE_INCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.TABLE_EXCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.COLUMN_EXCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.COLUMN_INCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.MSG_KEY_COLUMNS, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL);
        validateConfigField(validatedConfig, RelationalDatabaseConnectorConfig.SNAPSHOT_LOCK_TIMEOUT_MS,
                RelationalDatabaseConnectorConfig.DEFAULT_SNAPSHOT_LOCK_TIMEOUT_MILLIS);
        validateConfigField(validatedConfig, PostgresConnectorConfig.TIME_PRECISION_MODE, TemporalPrecisionMode.ADAPTIVE);
        validateConfigField(validatedConfig, PostgresConnectorConfig.DECIMAL_HANDLING_MODE, PostgresConnectorConfig.DecimalHandlingMode.PRECISE);
        validateConfigField(validatedConfig, PostgresConnectorConfig.SSL_SOCKET_FACTORY, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.TCP_KEEPALIVE, true);
        validateConfigField(validatedConfig, PostgresConnectorConfig.LOGICAL_DECODING_MESSAGE_PREFIX_EXCLUDE_LIST, null);
        validateConfigField(validatedConfig, PostgresConnectorConfig.LOGICAL_DECODING_MESSAGE_PREFIX_INCLUDE_LIST, null);
    }

    @Test
    void shouldValidateReplicationSlotName() throws Exception {
        Configuration config = Configuration.create()
                .with(PostgresConnectorConfig.SLOT_NAME, "xx-aa")
                .build();
        PostgresConnector connector = new PostgresConnector();
        Config validatedConfig = connector.validate(config.asMap());

        assertConfigurationErrors(validatedConfig, PostgresConnectorConfig.SLOT_NAME, 1);
    }

    @Test
    void shouldSupportSSLParameters() throws Exception {
        // the default docker image we're testing against doesn't use SSL, so check that the connector fails to start when
        // SSL is enabled
        Configuration config = TestHelper.defaultConfig().with(PostgresConnectorConfig.SSL_MODE,
                PostgresConnectorConfig.SecureConnectionMode.REQUIRED).build();
        start(PostgresConnector.class, config, (success, msg, error) -> {
            if (TestHelper.shouldSSLConnectionFail()) {
                // we expect the task to fail at startup when we're printing the server info
                assertThat(success).isFalse();
                assertThat(error).isInstanceOf(DebeziumException.class);
                Throwable cause = error.getCause();
                assertThat(cause).isInstanceOf(SQLException.class);
                assertThat(PSQLState.CONNECTION_REJECTED.getState().equals(((SQLException) cause).getSQLState()));
            }
        });
        if (TestHelper.shouldSSLConnectionFail()) {
            assertConnectorNotRunning();
        }
        else {
            assertConnectorIsRunning();
            Thread.sleep(10000);
            stopConnector();
        }
    }

    @Test
    void shouldProduceEventsWithInitialSnapshot() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // insert some more records
        TestHelper.execute(INSERT_STMT);

        // start the connector back up and check that a new snapshot has not been performed (we're running initial only mode)
        // but the 2 records that we were inserted while we were down will be retrieved
        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();

        assertRecordsAfterInsert(2, 3, 3);
    }

    @Test
    @FixFor("DBZ-1235")
    public void shouldUseMillisecondsForTransactionCommitTime() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        start(PostgresConnector.class, TestHelper.defaultConfig().build());
        assertConnectorIsRunning();

        // check records from snapshot
        Instant inst = Instant.now();
        // Milliseconds since epoch, may overflow
        final long millisSnapshot = TimeUnit.SECONDS.toMillis(inst.getEpochSecond()) + TimeUnit.NANOSECONDS.toMillis(inst.getNano());
        SourceRecords actualRecords = consumeRecordsByTopic(2);
        actualRecords.forEach(sourceRecord -> assertSourceInfoMillisecondTransactionTimestamp(sourceRecord, millisSnapshot, TimeUnit.MINUTES.toMillis(1L)));

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        // check records from streaming
        inst = Instant.now();
        // Milliseconds since epoch, may overflow
        final long millisStream = TimeUnit.SECONDS.toMillis(inst.getEpochSecond()) + TimeUnit.NANOSECONDS.toMillis(inst.getNano());
        actualRecords = consumeRecordsByTopic(2);
        actualRecords.forEach(sourceRecord -> assertSourceInfoMillisecondTransactionTimestamp(sourceRecord, millisStream, TimeUnit.MINUTES.toMillis(1L)));
    }

    @Test
    @FixFor("DBZ-1161")
    public void shouldConsumeMessagesFromSnapshot() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        final int recordCount = 100;

        for (int i = 0; i < recordCount - 1; i++) {
            TestHelper.execute(INSERT_STMT);
        }
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, recordCount / 2)
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1");
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted();
        SourceRecords records = consumeRecordsByTopic(recordCount);
        assertThat(records.recordsForTopic("test_server.s1.a")).hasSize(recordCount);
    }

    @Test
    void shouldConsumeMessagesFromSnapshotOld() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        final int recordCount = 100;

        for (int i = 0; i < recordCount - 1; i++) {
            TestHelper.execute(INSERT_STMT);
        }
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, recordCount / 2)
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1");
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted();
        SourceRecords records = consumeRecordsByTopic(recordCount);
        assertThat(records.recordsForTopic("test_server.s1.a")).hasSize(recordCount);
    }

    @Test
    @FixFor("DBZ-997")
    public void shouldReceiveChangesForChangePKColumnDefinition() throws Exception {
        // Testing.Print.enable();
        final String slotName = "pkcolumndef" + new Random().nextInt(100);
        TestHelper.create().dropReplicationSlot(slotName);
        try {
            final PostgresConnectorConfig config = new PostgresConnectorConfig(TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.INCLUDE_UNKNOWN_DATATYPES, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "changepk")
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SLOT_NAME, slotName)
                    .build());

            final String newPkField = "newpk";
            final String topicName = topicName("changepk.test_table");

            TestHelper.execute(
                    "CREATE SCHEMA IF NOT EXISTS changepk;",
                    "DROP TABLE IF EXISTS changepk.test_table;",
                    "CREATE TABLE changepk.test_table (pk SERIAL, text TEXT, PRIMARY KEY(pk));",
                    "INSERT INTO changepk.test_table(text) VALUES ('insert');");

            start(PostgresConnector.class, config.getConfig());

            assertConnectorIsRunning();

            // wait for snapshot completion
            SourceRecords records = consumeRecordsByTopic(1);

            TestHelper.execute(
                    "ALTER TABLE changepk.test_table DROP CONSTRAINT test_table_pkey;"
                            + "ALTER TABLE changepk.test_table RENAME COLUMN pk TO newpk;"
                            + "ALTER TABLE changepk.test_table ADD PRIMARY KEY(newpk);"
                            + "INSERT INTO changepk.test_table VALUES(2, 'newpkcol')");
            records = consumeRecordsByTopic(1);

            SourceRecord insertRecord = records.recordsForTopic(topicName).get(0);
            assertEquals(topicName, insertRecord.topic());
            VerifyRecord.isValidInsert(insertRecord, "newpk", 2);

            TestHelper.execute(
                    "ALTER TABLE changepk.test_table ADD COLUMN pk2 SERIAL;"
                            + "ALTER TABLE changepk.test_table DROP CONSTRAINT test_table_pkey;"
                            + "ALTER TABLE changepk.test_table ADD PRIMARY KEY(newpk,pk2);"
                            + "INSERT INTO changepk.test_table VALUES(3, 'newpkcol', 8)");
            records = consumeRecordsByTopic(1);

            insertRecord = records.recordsForTopic(topicName).get(0);
            assertEquals(topicName, insertRecord.topic());
            VerifyRecord.isValidInsert(insertRecord, newPkField, 3);
            VerifyRecord.isValidInsert(insertRecord, "pk2", 8);

            stopConnector();

            // De-synchronize JDBC PK info and decoded event schema
            TestHelper.execute("INSERT INTO changepk.test_table VALUES(4, 'newpkcol', 20)");
            TestHelper.execute(
                    "ALTER TABLE changepk.test_table DROP CONSTRAINT test_table_pkey;"
                            + "ALTER TABLE changepk.test_table DROP COLUMN pk2;"
                            + "ALTER TABLE changepk.test_table ADD COLUMN pk3 SERIAL;"
                            + "ALTER TABLE changepk.test_table ADD PRIMARY KEY(newpk,pk3);"
                            + "INSERT INTO changepk.test_table VALUES(5, 'dropandaddpkcol',10)");

            start(PostgresConnector.class, config.getConfig());

            records = consumeRecordsByTopic(2);

            insertRecord = records.recordsForTopic(topicName).get(0);
            assertEquals(topicName, insertRecord.topic());
            VerifyRecord.isValidInsert(insertRecord, newPkField, 4);
            Struct key = (Struct) insertRecord.key();
            // The problematic record PK info is temporarily desynced
            assertThat(key.schema().field("pk2")).isNull();
            assertThat(key.schema().field("pk3")).isNull();

            insertRecord = records.recordsForTopic(topicName).get(1);
            assertEquals(topicName, insertRecord.topic());
            VerifyRecord.isValidInsert(insertRecord, newPkField, 5);
            VerifyRecord.isValidInsert(insertRecord, "pk3", 10);
            key = (Struct) insertRecord.key();
            assertThat(key.schema().field("pk2")).isNull();

            stopConnector();
            TestHelper.create().dropReplicationSlot(slotName);

            TestHelper.execute("DROP SCHEMA IF EXISTS changepk CASCADE;");
        }
        catch (Throwable t) {
            // Ideally we want tests to cleanup after themselves in the event of a failure.
            // Since this test creates a random named slot every time there is the possibility that the
            // test fails and therefore the slot is not dropped, which can be problematic for environments
            // where there are limited logical replication slots configured.
            stopConnector(null);
            TestHelper.create().dropReplicationSlot(slotName);
            throw t;
        }
    }

    @Test
    void shouldReceiveChangesForChangeColumnDefault() throws Exception {
        // Testing.Print.enable();
        final String slotName = "default_change" + new Random().nextInt(100);
        TestHelper.create().dropReplicationSlot(slotName);
        try {
            final PostgresConnectorConfig config = new PostgresConnectorConfig(TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.INCLUDE_UNKNOWN_DATATYPES, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "default_change")
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SLOT_NAME, slotName)
                    .build());

            final String topicName = topicName("default_change.test_table");

            TestHelper.execute(
                    "CREATE SCHEMA IF NOT EXISTS default_change;",
                    "DROP TABLE IF EXISTS default_change.test_table;",
                    "CREATE TABLE default_change.test_table (pk SERIAL, i INT DEFAULT 1, text TEXT DEFAULT 'foo', PRIMARY KEY(pk));",
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);");

            start(PostgresConnector.class, config.getConfig());

            assertConnectorIsRunning();
            waitForSnapshotToBeCompleted();

            // check the records from the snapshot
            final SourceRecords snapshotRecords = consumeRecordsByTopic(1);

            final Integer pkExpectedDefault = 0;
            final Integer snapshotIntDefault = 1;
            final String snapshotTextDefault = "foo";
            snapshotRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 1);
                assertValueField(snapshotRecord, "after/i", snapshotIntDefault);
                assertValueField(snapshotRecord, "after/text", snapshotTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(snapshotIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(snapshotTextDefault);
            });

            waitForStreamingRunning();

            TestHelper.execute(
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);",
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);",
                    "ALTER TABLE default_change.test_table ALTER COLUMN i SET DEFAULT 2;",
                    "ALTER TABLE default_change.test_table ALTER COLUMN text SET DEFAULT 'bar';",
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);",
                    "ALTER TABLE default_change.test_table ALTER COLUMN i SET DEFAULT 3;",
                    "ALTER TABLE default_change.test_table ALTER COLUMN text SET DEFAULT 'baz';",
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);");

            final Integer secondIntDefault = 2;
            final String secondTextDefault = "bar";
            final Integer thirdIntDefault = 3;
            final String thirdTextDefault = "baz";

            final Integer schemaIntDefaultAfterAlter = DecoderDifferences.areDefaultValuesRefreshedEagerly() ? thirdIntDefault : snapshotIntDefault;
            final String schemaTextDefaultAfterAlter = DecoderDifferences.areDefaultValuesRefreshedEagerly() ? thirdTextDefault : snapshotTextDefault;

            // check records inserted with i=1, text='foo' default
            final SourceRecords firstBatchRecords = consumeRecordsByTopic(2);

            firstBatchRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/i", snapshotIntDefault);
                assertValueField(snapshotRecord, "after/text", snapshotTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(schemaIntDefaultAfterAlter);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(schemaTextDefaultAfterAlter);
            });

            // check records inserted with i=2, text='bar' default
            final SourceRecords secondBatchRecords = consumeRecordsByTopic(1);

            secondBatchRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/i", secondIntDefault);
                assertValueField(snapshotRecord, "after/text", secondTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(schemaIntDefaultAfterAlter);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(schemaTextDefaultAfterAlter);
            });

            // check records inserted with i=3, text='baz' default
            final SourceRecords thirdBatchRecords = consumeRecordsByTopic(1);

            thirdBatchRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/i", thirdIntDefault);
                assertValueField(snapshotRecord, "after/text", thirdTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(schemaIntDefaultAfterAlter);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(schemaTextDefaultAfterAlter);
            });

            // restart the connector, starting with a new record which should have refreshed schema
            stopConnector();

            TestHelper.execute("INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);");

            start(PostgresConnector.class, config.getConfig());

            assertConnectorIsRunning();

            // check that the schema defaults will be in-sync after restart refreshes schema
            final SourceRecords afterRestartRecords = consumeRecordsByTopic(1);

            afterRestartRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 6);
                assertValueField(snapshotRecord, "after/i", thirdIntDefault);
                assertValueField(snapshotRecord, "after/text", thirdTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(thirdIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(thirdTextDefault);
            });

            TestHelper.execute(
                    "ALTER TABLE default_change.test_table ALTER COLUMN i SET DEFAULT 4;",
                    "ALTER TABLE default_change.test_table ALTER COLUMN text SET DEFAULT 'boo';",
                    "ALTER TABLE default_change.test_table ADD COLUMN tstz TIMESTAMPTZ DEFAULT '2021-03-20 14:44:28 +1'::TIMESTAMPTZ;",
                    "INSERT INTO default_change.test_table(i, text, tstz) VALUES (DEFAULT, DEFAULT, DEFAULT);");

            // check that the schema defaults will be in-sync after column changes refreshes schema
            final Integer refreshedIntDefault = 4;
            final String refreshedTextDefault = "boo";
            final String refreshedTstzDefault = "2021-03-20T13:44:28.000000Z";
            final SourceRecords afterRefreshRecords = consumeRecordsByTopic(1);

            afterRefreshRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 7);
                assertValueField(snapshotRecord, "after/i", refreshedIntDefault);
                assertValueField(snapshotRecord, "after/text", refreshedTextDefault);
                assertValueField(snapshotRecord, "after/tstz", refreshedTstzDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(refreshedIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(refreshedTextDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "tstz")).isEqualTo(refreshedTstzDefault);
            });

            stopConnector();
            TestHelper.create().dropReplicationSlot(slotName);

            TestHelper.execute("DROP SCHEMA IF EXISTS default_change CASCADE;");
        }
        catch (Throwable t) {
            stopConnector(null);
            TestHelper.create().dropReplicationSlot(slotName);
            throw t;
        }
    }

    @Test
    void showThatSchemaColumnDefaultMayApplyRetroactively() throws Exception {
        // Testing.Print.enable();
        final String slotName = "default_change" + new Random().nextInt(100);
        try (PostgresConnection conn = TestHelper.create()) {
            conn.dropReplicationSlot(slotName);
        }
        try {
            final PostgresConnectorConfig config = new PostgresConnectorConfig(TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.INCLUDE_UNKNOWN_DATATYPES, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "default_change")
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                    .with(PostgresConnectorConfig.SLOT_NAME, slotName)
                    .build());

            final String topicName = topicName("default_change.test_table");

            TestHelper.execute(
                    "CREATE SCHEMA IF NOT EXISTS default_change;",
                    "DROP TABLE IF EXISTS default_change.test_table;",
                    "CREATE TABLE default_change.test_table (pk SERIAL, i INT DEFAULT 1, text TEXT DEFAULT 'foo', PRIMARY KEY(pk));",
                    "INSERT INTO default_change.test_table(i, text) VALUES (DEFAULT, DEFAULT);");

            start(PostgresConnector.class, config.getConfig());

            assertConnectorIsRunning();
            waitForSnapshotToBeCompleted();

            // check the records from the snapshot
            final SourceRecords snapshotRecords = consumeRecordsByTopic(1);

            final Integer pkExpectedDefault = 0;
            final Integer initialIntDefault = 1;
            final String initialTextDefault = "foo";
            snapshotRecords.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 1);
                assertValueField(snapshotRecord, "after/i", initialIntDefault);
                assertValueField(snapshotRecord, "after/text", initialTextDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(initialIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(initialTextDefault);
            });

            stopConnector();

            // default changes interwoven with updates while connector stopped
            TestHelper.execute("ALTER TABLE default_change.test_table ADD COLUMN bi BIGINT DEFAULT 1;",
                    "INSERT INTO default_change.test_table(i, text, bi) VALUES (DEFAULT, DEFAULT, DEFAULT);",
                    "ALTER TABLE default_change.test_table ALTER COLUMN i SET DEFAULT 2;",
                    "ALTER TABLE default_change.test_table ALTER COLUMN text SET DEFAULT 'bar';",
                    "ALTER TABLE default_change.test_table ALTER COLUMN bi SET DEFAULT 2;",
                    "ALTER TABLE default_change.test_table ADD COLUMN tstz TIMESTAMPTZ DEFAULT '2021-03-20 14:44:28 +1'::TIMESTAMPTZ;",
                    "INSERT INTO default_change.test_table(i, text, bi, tstz) VALUES (DEFAULT, DEFAULT, DEFAULT, DEFAULT);");

            start(PostgresConnector.class, config.getConfig());

            assertConnectorIsRunning();

            // check that the schema defaults will be in-sync after restart refreshes schema
            final Integer refreshedIntDefault = 2;
            final String refreshedTextDefault = "bar";
            final Long initialBigIntDefault = 1L;
            final Long refreshedBigIntDefault = 2L;
            final String refreshedTstzDefault = "2021-03-20T13:44:28.000000Z";
            final SourceRecords oldOfflineRecord = consumeRecordsByTopic(1);

            // record fields will have the default value that was applied on insert, but schema will show the current default value
            oldOfflineRecord.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 2);
                assertValueField(snapshotRecord, "after/i", initialIntDefault);
                assertValueField(snapshotRecord, "after/text", initialTextDefault);
                assertValueField(snapshotRecord, "after/bi", initialBigIntDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(refreshedIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(refreshedTextDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "bi")).isEqualTo(refreshedBigIntDefault);
                assertThat(getRecordFieldFromAfter(snapshotRecord, "tstz")).isNull();
            });

            final SourceRecords latestOfflineRecord = consumeRecordsByTopic(1);

            latestOfflineRecord.recordsForTopic(topicName).forEach(snapshotRecord -> {
                assertValueField(snapshotRecord, "after/pk", 3);
                assertValueField(snapshotRecord, "after/i", refreshedIntDefault);
                assertValueField(snapshotRecord, "after/text", refreshedTextDefault);
                assertValueField(snapshotRecord, "after/bi", refreshedBigIntDefault);
                assertValueField(snapshotRecord, "after/tstz", refreshedTstzDefault);

                assertThat(readRecordFieldDefault(snapshotRecord, "pk")).isEqualTo(pkExpectedDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "i")).isEqualTo(refreshedIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "text")).isEqualTo(refreshedTextDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "bi")).isEqualTo(refreshedBigIntDefault);
                assertThat(readRecordFieldDefault(snapshotRecord, "tstz")).isEqualTo(refreshedTstzDefault);
            });

            stopConnector();
            try (PostgresConnection conn = TestHelper.create()) {
                conn.dropReplicationSlot(slotName);
            }

            TestHelper.execute("DROP SCHEMA IF EXISTS default_change CASCADE;");
        }
        catch (Throwable t) {
            stopConnector(null);
            TestHelper.create().dropReplicationSlot(slotName);
            throw t;
        }
    }

    private static Object readRecordFieldDefault(SourceRecord record, String field) {
        return getRecordFieldFromAfter(record, field).schema().defaultValue();
    }

    private static org.apache.kafka.connect.data.Field getRecordFieldFromAfter(SourceRecord record, String field) {
        return ((Struct) record.value()).getStruct("after").schema().field(field);
    }

    @Test
    @FixFor("DBZ-1021")
    @SkipWhenDecoderPluginNameIs(value = SkipWhenDecoderPluginNameIs.DecoderPluginName.PGOUTPUT, reason = "Pgoutput will generate insert statements even for dropped tables, column optionality will default to true however")
    public void shouldIgnoreEventsForDeletedTable() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        waitForStreamingRunning();

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // insert some more records and deleted the table
        TestHelper.execute(INSERT_STMT);
        TestHelper.execute("DROP TABLE s1.a");

        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics()).hasSize(1);
        assertThat(actualRecords.recordsForTopic(topicName("s2.a"))).hasSize(1);
    }

    @Test
    @FixFor("DBZ-1021")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Pgoutput will generate insert statements even for dropped tables, column optionality will default to true however")
    public void shouldNotIgnoreEventsForDeletedTable() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        waitForStreamingRunning();

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // insert some more records and deleted the table
        TestHelper.execute(INSERT_STMT);
        TestHelper.execute("DROP TABLE s1.a");

        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.topics()).hasSize(2);
        assertThat(actualRecords.recordsForTopic(topicName("s1.a"))).hasSize(1);
        assertThat(actualRecords.recordsForTopic(topicName("s2.a"))).hasSize(1);
    }

    @Test
    void shouldIgnoreViews() throws Exception {
        TestHelper.execute(
                SETUP_TABLES_STMT +
                        "CREATE VIEW s1.myview AS SELECT * from s1.a;");
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        waitForStreamingRunning();

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // insert some more records
        TestHelper.execute(INSERT_STMT);

        // start the connector back up and check that a new snapshot has not been performed (we're running initial only mode)
        // but the 2 records that we were inserted while we were down will be retrieved
        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        assertRecordsAfterInsert(2, 3, 3);
    }

    @Test
    void shouldLimitDecoderLog() throws Exception {
        LogInterceptor interceptor = new LogInterceptor(AbstractMessageDecoder.class);
        TestHelper.execute(
                SETUP_TABLES_STMT +
                        "CREATE VIEW s1.myview AS SELECT * from s1.a;");
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        waitForStreamingRunning();

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // insert some more records
        TestHelper.execute(INSERT_STMT);

        // start the connector back up and check that a new snapshot has not been performed (we're running initial only mode)
        // but the 2 records that we were inserted while we were down will be retrieved
        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        assertRecordsAfterInsert(2, 3, 3);

        assertEquals(1, interceptor.countOccurrences("identified as already processed"),
                "There should be at most one log message every 10 seconds");
    }

    @Test
    @FixFor("DBZ-693")
    public void shouldExecuteOnConnectStatements() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.ON_CONNECT_STATEMENTS, "INSERT INTO s1.a (aa) VALUES (2); INSERT INTO s2.a (aa, bb) VALUES (2, 'hello;; world');")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        // JdbcConnection#connection() is called multiple times during connector start-up,
        // so the given statements will be executed multiple times, resulting in multiple
        // records. Note that the required number of records can vary if the number of
        // connection() invocations changes due to future implementation updates.
        SourceRecords actualRecords = consumeRecordsByTopic(7);
        assertKey(actualRecords.allRecordsInOrder().get(0), "pk", 1);
        assertKey(actualRecords.allRecordsInOrder().get(1), "pk", 2);

        // Here we're interested just in the first insert for s2.a.
        // Note that the index passed to get() may also need to be updated if the number
        // of generated records changes in the future.
        assertValueField(actualRecords.allRecordsInOrder().get(6), "after/bb", "hello; world");
    }

    @Test
    void shouldProduceEventsWhenSnapshotsAreNeverAllowed() throws InterruptedException {
        // Testing.Print.enable();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForDefaultReplicationSlotBeActive();

        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();

        // insert and verify 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);
    }

    @Test
    void shouldNotProduceEventsWithInitialOnlySnapshot() throws InterruptedException {
        // Testing.Print.enable();
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);

        // insert and verify that no events were received since the connector should not be streaming changes
        TestHelper.execute(INSERT_STMT);
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);
        // there shouldn't be any records
        assertNoRecordsToConsume();
    }

    @Test
    void shouldProduceEventsWhenAlwaysTakingSnapshots() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.ALWAYS.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        // insert and verify 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // start the connector back up and check that a new snapshot has been performed
        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        assertRecordsFromSnapshot(4, 1, 2, 1, 2);
    }

    @Test
    void shouldResumeSnapshotIfFailingMidstream() throws Exception {
        // insert another set of rows so we can stop at certain point
        CountDownLatch latch = new CountDownLatch(1);
        String setupStmt = SETUP_TABLES_STMT + INSERT_STMT;
        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);
        DebeziumEngine.CompletionCallback completionCallback = (success, message, error) -> {
            if (error != null) {
                latch.countDown();
            }
            else {
                fail("A controlled exception was expected....");
            }
        };
        start(PostgresConnector.class, configBuilder.build(), completionCallback, stopOnPKPredicate(2));
        // wait until we know we've raised the exception at startup AND the engine has been shutdown
        if (!latch.await(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)) {
            fail("did not reach stop condition in time");
        }
        // wait until we know we've raised the exception at startup AND the engine has been shutdown
        assertConnectorNotRunning();
        // just drain all the records
        consumeAvailableRecords(record -> {
        });
        // stop the engine altogether
        stopConnector();
        // make sure there are no records to consume
        assertNoRecordsToConsume();
        // start the connector back up and check that it took another full snapshot since previously it was stopped midstream
        start(PostgresConnector.class, configBuilder.with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());
        assertConnectorIsRunning();

        // check that the snapshot was recreated
        assertRecordsFromSnapshot(4, 1, 2, 1, 2);

        // and we can stream records
        // insert and verify 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 3, 3);
    }

    @Test
    @FixFor("DBZ-1857")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 10, reason = "Database version less than 10.0")
    public void shouldRecoverFromRetriableException() throws Exception {
        // Testing.Print.enable();
        String setupStmt = SETUP_TABLES_STMT;
        TestHelper.execute(setupStmt);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        assertRecordsFromSnapshot(2, 1, 1);

        // DBZ-5408 make sure regular streaming is fully running
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // kill all opened connections to the database
        TestHelper.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_type='walsender'");
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 3, 3);
    }

    @Test
    void shouldUpdateReplicaIdentity() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        String setupStmt = SETUP_TABLES_STMT;
        TestHelper.execute(setupStmt);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s1.a:FULL,s2.a:DEFAULT")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        try (PostgresConnection connection = TestHelper.create()) {
            TableId tableIds1 = new TableId("", "s1", "a");
            TableId tableIds2 = new TableId("", "s2", "a");
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL, connection.readReplicaIdentityInfo(tableIds1).getReplicaIdentity());
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.DEFAULT, connection.readReplicaIdentityInfo(tableIds2).getReplicaIdentity());
            assertThat(logInterceptor.containsMessage(String.format("Replica identity set to FULL for table '%s'", tableIds1))).isTrue();
            assertThat(logInterceptor.containsMessage(String.format("Replica identity for table '%s' is already DEFAULT", tableIds2))).isTrue();
        }
    }

    @Test
    void shouldUpdateReplicaIdentityWithRegExp() throws Exception {

        TestHelper.executeDDL("postgres_create_multiple_tables.ddl");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "(.*).a:FULL,s2.*:NOTHING")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        try (PostgresConnection connection = TestHelper.create()) {
            TableId tableIds1a = new TableId("", "s1", "a");
            TableId tableIds2b = new TableId("", "s2", "b");
            TableId tableIds2c = new TableId("", "s2", "c");
            TableId tableIds3a = new TableId("", "s3", "a");
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL, connection.readReplicaIdentityInfo(tableIds1a).getReplicaIdentity());
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL, connection.readReplicaIdentityInfo(tableIds3a).getReplicaIdentity());
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.NOTHING, connection.readReplicaIdentityInfo(tableIds2b).getReplicaIdentity());
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.NOTHING, connection.readReplicaIdentityInfo(tableIds2c).getReplicaIdentity());
        }
    }

    @Test
    void shouldNotUpdateReplicaIdentityWithRegExpDuplicated() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.executeDDL("postgres_create_multiple_tables.ddl");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s.*:FULL,s2.*:NOTHING")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(10, TimeUnit.SECONDS);

        assertThat(logInterceptor.containsErrorMessage("Unable to update Replica Identity for table s2.c")).isTrue();
        assertThat(logInterceptor.containsStacktraceElement("More than one Regular expressions matched table s2.c")).isTrue();
        assertThat(logInterceptor.containsErrorMessage("Unable to update Replica Identity for table s2.b")).isTrue();
        assertThat(logInterceptor.containsStacktraceElement("More than one Regular expressions matched table s2.b")).isTrue();
    }

    @Test
    void shouldUpdateReplicaIdentityWithOneTable() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        String setupStmt = SETUP_TABLES_STMT;
        TestHelper.execute(setupStmt);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s1.a:FULL")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        try (PostgresConnection connection = TestHelper.create()) {
            TableId tableIds1 = new TableId("", "s1", "a");
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL.toString(), connection.readReplicaIdentityInfo(tableIds1).toString());
            assertThat(logInterceptor.containsMessage(String.format("Replica identity set to FULL for table '%s'", tableIds1))).isTrue();
        }
    }

    @Test
    void shouldUpdateReplicaIdentityUsingIndex() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        String setupStmt = SETUP_TABLES_STMT;
        TestHelper.execute(setupStmt);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s1.a:FULL,s2.a:INDEX a_pkey")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        try (PostgresConnection connection = TestHelper.create()) {
            TableId tableIds1 = new TableId("", "s1", "a");
            TableId tableIds2 = new TableId("", "s2", "a");
            String index_name = connection.readIndexOfReplicaIdentity(tableIds2);
            ReplicaIdentityInfo replicaIdentityTable2 = connection.readReplicaIdentityInfo(tableIds2);
            replicaIdentityTable2.setIndexName(index_name);

            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL.toString(), connection.readReplicaIdentityInfo(tableIds1).toString());
            ReplicaIdentityInfo replicaIdentityIndex = new ReplicaIdentityInfo(ReplicaIdentityInfo.ReplicaIdentity.INDEX, "a_pkey");
            assertEquals(replicaIdentityIndex.toString(), replicaIdentityTable2.toString());
            assertThat(logInterceptor.containsMessage(String.format("Replica identity set to FULL for table '%s'", tableIds1))).isTrue();
            assertThat(logInterceptor.containsMessage(String.format("Replica identity set to USING INDEX %s for table '%s'", index_name, tableIds2))).isTrue();
        }
    }

    @Test
    void shouldLogOwnershipErrorForReplicaIdentityUpdate() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresConnection.class);

        TestHelper.executeDDL("postgres_create_role_specific_tables.ddl");

        try {
            Configuration config = TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                    .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s1.a:FULL,s2.a:DEFAULT")
                    .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.DISABLED.getValue())
                    .with("database.user", "role_2")
                    .with("database.password", "role_2_pass")
                    .build();

            start(PostgresConnector.class, config);
            assertConnectorIsRunning();

            waitForStreamingRunning();

            // Waiting for Replica Identity is updated
            waitForAvailableRecords(5, TimeUnit.SECONDS);

            assertThat(logInterceptor.containsMessage(String.format("Replica identity could not be updated because of lack of privileges"))).isTrue();
        }
        finally {
            stopConnector();
            // The DDL script creates the publication regardless of the decoder, so it must be
            // dropped regardless of the decoder too, otherwise it leaks into subsequent tests.
            TestHelper.execute("DROP PUBLICATION IF EXISTS " + ReplicationConnection.Builder.DEFAULT_PUBLICATION_NAME + ";");
        }
    }

    @Test
    void shouldCheckTablesToUpdateReplicaIdentityAreCaptured() throws Exception {

        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        String setupStmt = SETUP_TABLES_STMT;
        TestHelper.execute(setupStmt);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.REPLICA_IDENTITY_AUTOSET_VALUES, "s1.a:FULL,s2.b:DEFAULT")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingRunning();

        // Waiting for Replica Identity is updated
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        try (PostgresConnection connection = TestHelper.create()) {
            TableId tableIds1 = new TableId("", "s1", "a");
            assertEquals(ReplicaIdentityInfo.ReplicaIdentity.FULL.toString(), connection.readReplicaIdentityInfo(tableIds1).toString());
            assertThat(logInterceptor.containsMessage(String.format("Replica identity set to FULL for table '%s'", tableIds1))).isTrue();

            assertThat(logInterceptor
                    .containsMessage(
                            "Replica identity for table 's2.a' will not be updated because Replica Identity is not defined on REPLICA_IDENTITY_AUTOSET_VALUES property"))
                    .isTrue();
        }
    }

    @Test
    void shouldTakeExcludeListFiltersIntoAccount() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "CREATE TABLE s1.b (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" +
                "ALTER TABLE s1.a ADD COLUMN bb integer;" +
                "INSERT INTO s1.a (aa, bb) VALUES (2, 2);" +
                "INSERT INTO s1.a (aa, bb) VALUES (3, 3);" +
                "INSERT INTO s1.b (aa, bb) VALUES (4, 4);" +
                "INSERT INTO s2.a (aa) VALUES (5);";
        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_EXCLUDE_LIST, "s2")
                .with(PostgresConnectorConfig.TABLE_EXCLUDE_LIST, ".+b")
                .with(PostgresConnectorConfig.COLUMN_EXCLUDE_LIST, ".+bb");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        // check the records from the snapshot take the filters into account
        SourceRecords actualRecords = consumeRecordsByTopic(4); // 3 records in s1.a and 1 in s1.b

        assertThat(actualRecords.recordsForTopic(topicName("s2.a"))).isNullOrEmpty();
        assertThat(actualRecords.recordsForTopic(topicName("s1.b"))).isNullOrEmpty();
        List<SourceRecord> recordsForS1a = actualRecords.recordsForTopic(topicName("s1.a"));
        assertThat(recordsForS1a.size()).isEqualTo(3);
        AtomicInteger pkValue = new AtomicInteger(1);
        recordsForS1a.forEach(record -> {
            VerifyRecord.isValidRead(record, PK_FIELD, pkValue.getAndIncrement());
            assertFieldAbsent(record, "bb");
        });

        // insert some more records and verify the filtering behavior
        String insertStmt = "INSERT INTO s1.b (aa, bb) VALUES (6, 6);" +
                "INSERT INTO s2.a (aa) VALUES (7);";
        TestHelper.execute(insertStmt);
        assertNoRecordsToConsume();
    }

    @Test
    void shouldTakeExcludeListFiltersIntoAccountLegacy() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "CREATE TABLE s1.b (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" +
                "ALTER TABLE s1.a ADD COLUMN bb integer;" +
                "INSERT INTO s1.a (aa, bb) VALUES (2, 2);" +
                "INSERT INTO s1.a (aa, bb) VALUES (3, 3);" +
                "INSERT INTO s1.b (aa, bb) VALUES (4, 4);" +
                "INSERT INTO s2.a (aa) VALUES (5);";
        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_EXCLUDE_LIST, "s2")
                .with(PostgresConnectorConfig.TABLE_EXCLUDE_LIST, ".+b")
                .with(PostgresConnectorConfig.COLUMN_EXCLUDE_LIST, ".+bb");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        // check the records from the snapshot take the filters into account
        SourceRecords actualRecords = consumeRecordsByTopic(4); // 3 records in s1.a and 1 in s1.b

        assertThat(actualRecords.recordsForTopic(topicName("s2.a"))).isNullOrEmpty();
        assertThat(actualRecords.recordsForTopic(topicName("s1.b"))).isNullOrEmpty();
        List<SourceRecord> recordsForS1a = actualRecords.recordsForTopic(topicName("s1.a"));
        assertThat(recordsForS1a.size()).isEqualTo(3);
        AtomicInteger pkValue = new AtomicInteger(1);
        recordsForS1a.forEach(record -> {
            VerifyRecord.isValidRead(record, PK_FIELD, pkValue.getAndIncrement());
            assertFieldAbsent(record, "bb");
        });

        // insert some more records and verify the filtering behavior
        String insertStmt = "INSERT INTO s1.b (aa, bb) VALUES (6, 6);" +
                "INSERT INTO s2.a (aa) VALUES (7);";
        TestHelper.execute(insertStmt);
        assertNoRecordsToConsume();
    }

    @Test
    @FixFor("DBZ-1962")
    public void shouldTakeColumnIncludeListFilterIntoAccount() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "ALTER TABLE s1.a ADD COLUMN bb integer;" +
                "ALTER TABLE s1.a ADD COLUMN cc char(12);" +
                "INSERT INTO s1.a (aa, bb) VALUES (2, 2);";

        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with("column.mask.with.5.chars", ".+cc")
                .with(PostgresConnectorConfig.COLUMN_INCLUDE_LIST, ".+aa,.+cc");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(1);
        List<SourceRecord> recordsForS1a = actualRecords.recordsForTopic(topicName("s1.a"));
        recordsForS1a.forEach(record -> {
            assertFieldAbsent(record, "bb");

            Struct recordValue = ((Struct) record.value());
            assertThat(recordValue.getStruct("after").getString("cc")).isEqualTo("*****");
        });
    }

    @Test
    @FixFor("DBZ-1546")
    public void shouldRemoveWhiteSpaceChars() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "CREATE TABLE s1.b (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
                "INSERT INTO s1.b (aa) VALUES (123);";

        String tableIncludeListWithWhitespace = "s1.a, s1.b";

        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, tableIncludeListWithWhitespace);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);

        List<SourceRecord> records = actualRecords.recordsForTopic(topicName("s1.b"));
        assertThat(records.size()).isEqualTo(1);

        SourceRecord record = records.get(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        String sourceTable = ((Struct) record.value()).getStruct("source").getString("table");
        assertThat(sourceTable).isEqualTo("b");
    }

    @Test
    void shouldRemoveWhiteSpaceCharsOld() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "CREATE TABLE s1.b (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
                "INSERT INTO s1.b (aa) VALUES (123);";

        String tableIncludeListWithWhitespace = "s1.a, s1.b";

        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, tableIncludeListWithWhitespace);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);

        List<SourceRecord> records = actualRecords.recordsForTopic(topicName("s1.b"));
        assertThat(records.size()).isEqualTo(1);

        SourceRecord record = records.get(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        String sourceTable = ((Struct) record.value()).getStruct("source").getString("table");
        assertThat(sourceTable).isEqualTo("b");
    }

    @Test
    @FixFor("DBZ-2118")
    public void shouldCloseTxAfterTypeQuery() throws Exception {
        String setupStmt = SETUP_TABLES_STMT;

        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.b")
                .with(PostgresConnectorConfig.INCLUDE_UNKNOWN_DATATYPES, true);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        TestHelper.execute("CREATE TABLE s1.b (pk SERIAL, aa isbn, PRIMARY KEY(pk));", "INSERT INTO s1.b (aa) VALUES ('978-0-393-04002-9')");
        SourceRecords actualRecords = consumeRecordsByTopic(1);

        List<SourceRecord> records = actualRecords.recordsForTopic(topicName("s1.b"));
        assertThat(records.size()).isEqualTo(1);

        SourceRecord record = records.get(0);
        VerifyRecord.isValidInsert(record, PK_FIELD, 1);
        final String isbn = new String(((Struct) record.value()).getStruct("after").getString("aa"));
        assertThat(isbn).isEqualTo("0-393-04002-X");

        TestHelper.assertNoOpenTransactions();
    }

    @Test
    @FixFor("DBZ-878")
    public void shouldReplaceInvalidTopicNameCharacters() throws Exception {
        String setupStmt = SETUP_TABLES_STMT +
                "CREATE TABLE s1.\"dbz_878_some|test@data\" (pk SERIAL, aa integer, PRIMARY KEY(pk));" +
                "INSERT INTO s1.\"dbz_878_some|test@data\" (aa) VALUES (123);";

        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1\\.dbz_878_some\\|test@data");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(1);

        List<SourceRecord> records = actualRecords.recordsForTopic(topicName("s1.dbz_878_some_test_data"));
        assertThat(records.size()).isEqualTo(1);

        SourceRecord record = records.get(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        String sourceTable = ((Struct) record.value()).getStruct("source").getString("table");
        assertThat(sourceTable).isEqualTo("dbz_878_some|test@data");
    }

    @Test
    @FixFor("DBZ-1245")
    public void shouldNotSendEmptyOffset() throws InterruptedException, SQLException {
        final String statement = "DROP SCHEMA IF EXISTS s1 CASCADE;" +
                "CREATE SCHEMA s1; " +
                "CREATE TABLE s1.a (pk SERIAL, aa integer, PRIMARY KEY(pk));";
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a")
                .with(Heartbeat.HEARTBEAT_INTERVAL, 10)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();
        // Generate empty logical decoding message
        TestHelper.execute(statement);
        waitForAvailableRecords(1000, TimeUnit.MILLISECONDS);

        SourceRecord record = consumeRecord();
        assertThat(record == null || !record.sourceOffset().isEmpty());
    }

    @Test
    @FixFor("DBZ-965")
    public void shouldRegularlyFlushLsn() throws InterruptedException, SQLException {
        final int recordCount = 10;
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a")
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();

        final Set<String> flushLsn = new HashSet<>();
        try (PostgresConnection connection = TestHelper.create()) {
            flushLsn.add(getConfirmedFlushLsn(connection));
            for (int i = 2; i <= recordCount + 2; i++) {
                TestHelper.execute(INSERT_STMT);

                final SourceRecords actualRecords = consumeRecordsByTopic(1);
                assertThat(actualRecords.topics().size()).isEqualTo(1);
                assertThat(actualRecords.recordsForTopic(topicName("s1.a")).size()).isEqualTo(1);

                // Wait max 2 seconds for LSN change
                try {
                    Awaitility.await().atMost(2, TimeUnit.SECONDS).ignoreExceptions().until(() -> flushLsn.add(getConfirmedFlushLsn(connection)));
                }
                catch (ConditionTimeoutException e) {
                    // We do not require all flushes to succeed in time
                }
            }
        }
        // Theoretically the LSN should change for each record but in reality there can be
        // unfortunate timings so let's suppose the change will happen in 75 % of cases
        assertThat(flushLsn.size()).isGreaterThanOrEqualTo((recordCount * 3) / 4);
    }

    @Test
    @FixFor("DBZ-2660")
    public void shouldRegularlyFlushLsnWithTxMonitoring() throws InterruptedException, SQLException {
        final int recordCount = 10;
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a")
                .with(PostgresConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();

        final String txTopic = topicName("transaction");
        TestHelper.execute(INSERT_STMT);
        final SourceRecords firstRecords = consumeDmlRecordsByTopic(1);
        assertThat(firstRecords.topics().size()).isEqualTo(2);
        assertThat(firstRecords.recordsForTopic(txTopic).size()).isGreaterThanOrEqualTo(2);
        assertThat(firstRecords.recordsForTopic(txTopic).get(1).sourceOffset().containsKey("lsn_commit")).isTrue();
        stopConnector();
        assertConnectorNotRunning();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
        // there shouldn't be any snapshot records, only potentially transaction messages
        assertOnlyTransactionRecordsToConsume();

        final Set<String> flushLsn = new HashSet<>();
        try (PostgresConnection connection = TestHelper.create()) {
            flushLsn.add(getConfirmedFlushLsn(connection));
            for (int i = 2; i <= recordCount + 2; i++) {
                TestHelper.execute(INSERT_STMT);

                final SourceRecords actualRecords = consumeDmlRecordsByTopic(1);
                assertThat(actualRecords.topics().size()).isEqualTo(2);
                assertThat(actualRecords.recordsForTopic(txTopic).size()).isGreaterThanOrEqualTo(2);
                assertThat(actualRecords.recordsForTopic(topicName("s1.a")).size()).isEqualTo(1);

                // Wait max 2 seconds for LSN change
                try {
                    Awaitility.await().atMost(2, TimeUnit.SECONDS).ignoreExceptions().until(() -> flushLsn.add(getConfirmedFlushLsn(connection)));
                }
                catch (ConditionTimeoutException e) {
                    // We do not require all flushes to succeed in time
                }
            }
        }
        // Theoretically the LSN should change for each record but in reality there can be
        // unfortunate timings so let's suppose the change will happen in 75 % of cases
        assertThat(flushLsn.size()).isGreaterThanOrEqualTo((recordCount * 3) / 4);
    }

    @Test
    @FixFor("DBZ-2456")
    public void shouldAllowForSelectiveSnapshot() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.ALWAYS.name())
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        /* Snapshot must be taken only for the listed tables */
        SourceRecords actualRecords = consumeRecordsByTopic(1);
        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));

        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs).isNull();
        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);

        /* streaming should work normally */
        TestHelper.execute(INSERT_STMT);
        actualRecords = consumeRecordsByTopic(2);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));

        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 2);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);

        stopConnector();

        /* start the connector back up and make sure snapshot is being taken */
        start(PostgresConnector.class, configBuilder
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_TABLES, "s2.a")
                .build());
        assertConnectorIsRunning();

        actualRecords = consumeRecordsByTopic(2);
        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));

        assertThat(s2recs.size()).isEqualTo(2);
        assertThat(s1recs).isNull();
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(1), PK_FIELD, 2);
    }

    @Test
    @FixFor("DBZ-1035")
    public void shouldAllowForExportedSnapshot() throws Exception {
        TestHelper.dropDefaultReplicationSlot();

        // Inside RecordsSnapshotProducer, we inject a new row into s1.a with aa=5 prior to executing the
        // actual snapshot. The snapshot reference is that of what the tables looked like at the time
        // the replication slot was created.
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        // Consume records from the snapshot
        SourceRecords actualRecords = consumeRecordsByTopic(2);

        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);

        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);

        // Insert 2 more rows
        // These are captured by the stream
        // NOTE: Manually tested the notion that if records were inserted between creation of replication slot and
        // the finalization of the snapshot that those records would be captured and streamed at this point.
        TestHelper.execute(INSERT_STMT);
        actualRecords = consumeRecordsByTopic(2);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);

        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 2);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);
        stopConnector();

        config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        TestHelper.execute(INSERT_STMT);

        actualRecords = consumeRecordsByTopic(2);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 3);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 3);
    }

    @Test
    @FixFor("DBZ-2288")
    @SkipWhenDecoderPluginNameIs(value = SkipWhenDecoderPluginNameIs.DecoderPluginName.PGOUTPUT, reason = "PgOutput needs publication for manually created slot")
    public void exportedSnapshotShouldNotSkipRecordOfParallelTx() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();

        // Testing.Print.enable();
        TestHelper.execute(SETUP_TABLES_STMT);
        TestHelper.execute(INSERT_STMT);

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, 2)
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 1)
                .build();
        final PostgresConnection pgConnection = TestHelper.create();
        pgConnection.setAutoCommit(false);
        pgConnection.executeWithoutCommitting(INSERT_STMT);
        final AtomicBoolean inserted = new AtomicBoolean();
        start(PostgresConnector.class, config, loggingCompletion(), x -> false, x -> {
            if (!inserted.get()) {
                TestHelper.execute(INSERT_STMT);
                try {
                    pgConnection.commit();
                }
                catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                inserted.set(true);
            }
        }, true);
        assertConnectorIsRunning();

        // Consume records from the snapshot
        SourceRecords actualRecords = consumeRecordsByTopic(4);

        // Consume records from concurrent transactions
        actualRecords = consumeRecordsByTopic(4);

        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(2);
        assertThat(s2recs.size()).isEqualTo(2);
    }

    @Test
    @FixFor("DBZ-2288")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication not supported")
    public void exportedSnapshotShouldNotSkipRecordOfParallelTxPgoutput() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute("CREATE PUBLICATION dbz_publication FOR ALL TABLES;");

        // Testing.Print.enable();
        TestHelper.execute(SETUP_TABLES_STMT);
        TestHelper.execute(INSERT_STMT);

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, 2)
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 1)
                .build();
        final PostgresConnection pgConnection = TestHelper.create();
        pgConnection.setAutoCommit(false);
        pgConnection.executeWithoutCommitting(INSERT_STMT);
        final AtomicBoolean inserted = new AtomicBoolean();
        start(PostgresConnector.class, config, loggingCompletion(), x -> false, x -> {
            if (!inserted.get()) {
                TestHelper.execute(INSERT_STMT);
                try {
                    pgConnection.commit();
                }
                catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                inserted.set(true);
            }
        }, true);
        assertConnectorIsRunning();

        // Consume records from the snapshot
        SourceRecords actualRecords = consumeRecordsByTopic(4);

        // Consume records from concurrent transactions
        actualRecords = consumeRecordsByTopic(4);

        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(2);
        assertThat(s2recs.size()).isEqualTo(2);
    }

    @Test
    @FixFor("DBZ-1437")
    public void shouldPerformSnapshotOnceForInitialOnlySnapshotMode() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresSnapshotChangeEventSource.class);

        TestHelper.dropDefaultReplicationSlot();

        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        // Lets wait for snapshot to finish before proceeding
        waitForSnapshotToBeCompleted("postgres", "test_server");

        // Lets perform some inserts, this shouldn't be captured.
        // This is because we only did snapshot and these would be added afterward.
        TestHelper.execute(INSERT_STMT);
        waitForAvailableRecords(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS);

        // Consume stream and make sure only the records at snapshot were generated
        SourceRecords actualRecords = consumeRecordsByTopic(2);

        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);

        // Stop the connector
        stopConnector();
        assertConnectorNotRunning();

        // Restart the connector again with initial-only
        // No snapshot should be produced and no records generated
        config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForConnectorShutdown("postgres", TestHelper.TEST_SERVER);

        // Stop the connector, verify that no snapshot was performed
        assertThat(logInterceptor.containsMessage("A previous offset indicating a completed snapshot has been found."))
                .isTrue();
    }

    @Test
    @FixFor("DBZ-2094")
    public void shouldResumeStreamingFromSlotPositionForCustomSnapshot() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        // Perform an regular snapshot
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomStartFromStreamingTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);

        stopConnector();

        // Insert records while connector is stopped
        TestHelper.execute(INSERT_STMT);

        // Perform catch up streaming and resnapshot everything
        config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomStartFromStreamingTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted();

        // Expect duplicate records from the snapshot and while streaming is running
        actualRecords = consumeRecordsByTopic(6);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(3);
        assertThat(s2recs.size()).isEqualTo(3);

        // Validate the first record is from streaming
        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 2);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);

        // Validate the rest of the records are from the snapshot
        VerifyRecord.isValidRead(s1recs.get(1), PK_FIELD, 1);
        VerifyRecord.isValidRead(s1recs.get(2), PK_FIELD, 2);
        VerifyRecord.isValidRead(s2recs.get(1), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(2), PK_FIELD, 2);

        TestHelper.assertNoOpenTransactions();
    }

    @Test
    @FixFor("DBZ-2094")
    public void customSnapshotterSkipsTablesOnRestart() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalSnapshotChangeEventSource.class);

        TestHelper.execute(SETUP_TABLES_STMT);
        // Perform an regular snapshot using the always snapshotter
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.ALWAYS.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);

        stopConnector();

        // Insert records while connector is stopped
        TestHelper.execute(INSERT_STMT);

        // Perform a custom partial snapshot
        config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomPartialTableTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.SNAPSHOT_QUERY_MODE, SnapshotQueryMode.CUSTOM)
                .with(PostgresConnectorConfig.SNAPSHOT_QUERY_MODE_CUSTOM_NAME, CustomPartialTableTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted();

        // wait for the second streaming phase
        waitForStreamingRunning();

        actualRecords = consumeRecordsByTopic(4);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(3);
        assertThat(s2recs.size()).isEqualTo(1);

        // streaming records
        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 2);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);

        // snapshot records
        VerifyRecord.isValidRead(s1recs.get(1), PK_FIELD, 1);
        VerifyRecord.isValidRead(s1recs.get(2), PK_FIELD, 2);

        assertNoRecordsToConsume();

        TestHelper.assertNoOpenTransactions();

        stopConnector(value -> assertThat(logInterceptor.containsMessage("For table 's2.a' the select statement was not provided, skipping table")).isTrue());
    }

    @Test
    @FixFor("DBZ-2094")
    public void customSnapshotterSkipsTablesOnRestartWithConcurrentTx() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalSnapshotChangeEventSource.class);

        // Testing.Print.enable();
        TestHelper.execute(SETUP_TABLES_STMT);
        // Perform an regular snapshot using the always snapshotter
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.ALWAYS.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(1);
        assertThat(s2recs.size()).isEqualTo(1);
        VerifyRecord.isValidRead(s1recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidRead(s2recs.get(0), PK_FIELD, 1);

        stopConnector();

        // Insert records while connector is stopped
        TestHelper.execute(INSERT_STMT);

        // Perform a custom partial snapshot
        config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomPartialTableTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.SNAPSHOT_QUERY_MODE, SnapshotQueryMode.CUSTOM)
                .with(PostgresConnectorConfig.SNAPSHOT_QUERY_MODE_CUSTOM_NAME, CustomPartialTableTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> {
                    // Required due to DBZ-3158, creates empty transaction
                    TestHelper.create().execute("vacuum full").close();
                    return MetricsHelper.getSnapshotMetric("postgres", TestHelper.TEST_SERVER, "SnapshotCompleted");
                });

        // wait for the second streaming phase
        waitForStreamingRunning();

        actualRecords = consumeRecordsByTopic(4);

        s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs.size()).isEqualTo(3);
        assertThat(s2recs.size()).isEqualTo(1);

        // streaming records
        VerifyRecord.isValidInsert(s1recs.get(0), PK_FIELD, 2);
        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);

        // snapshot records
        VerifyRecord.isValidRead(s1recs.get(1), PK_FIELD, 1);
        VerifyRecord.isValidRead(s1recs.get(2), PK_FIELD, 2);

        assertNoRecordsToConsume();

        TestHelper.assertNoOpenTransactions();

        stopConnector(value -> assertThat(logInterceptor.containsMessage("For table 's2.a' the select statement was not provided, skipping table")).isTrue());
    }

    @Test
    @FixFor("DBZ-2608")
    public void testCustomSnapshotterSnapshotCompleteLifecycleHook() throws Exception {
        TestHelper.execute("DROP SCHEMA IF EXISTS s1 CASCADE;" +
                "CREATE SCHEMA s1; " +
                "CREATE TABLE s1.lifecycle_state (hook text, state text, PRIMARY KEY(hook));");
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomLifecycleHookTestSnapshot.class.getName())
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted();

        try (PostgresConnection connection = TestHelper.create()) {
            List<String> snapshotCompleteState = connection.queryAndMap(
                    "SELECT state FROM s1.lifecycle_state WHERE hook like 'snapshotComplete'",
                    rs -> {
                        final List<String> ret = new ArrayList<>();
                        while (rs.next()) {
                            ret.add(rs.getString(1));
                        }
                        return ret;
                    });
            assertEquals(Collections.singletonList("complete"), snapshotCompleteState);
        }
    }

    @Test
    void shouldNotWarnAboutMissingSelectSelectStatementForSignalDataCollection() throws InterruptedException {
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalSnapshotChangeEventSource.class);

        TestHelper.execute(SETUP_TABLES_STMT + "CREATE TABLE s1.debezium_signal (id varchar(32), type varchar(32), data varchar(2048));");
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, "s1.debezium_signal")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        assertThat(consumeRecordsByTopic(1).recordsForTopic(topicName("s2.a")).size()).isEqualTo(1);
        assertThat(logInterceptor.containsWarnMessage("For table 's1.debezium_signal' the select statement was not provided, skipping table"))
                .as("There should be no warning that the signal data collection is skipped").isFalse();
    }

    private String getConfirmedFlushLsn(PostgresConnection connection) throws SQLException {
        return getConfirmedFlushLsn(
                connection,
                TestHelper.decoderPlugin(),
                ReplicationConnection.Builder.DEFAULT_SLOT_NAME);
    }

    private String getConfirmedFlushLsn(PostgresConnection connection, LogicalDecoder decoder, String slotName) throws SQLException {
        final String lsn = connection.prepareQueryAndMap(
                "select confirmed_flush_lsn from pg_replication_slots where slot_name = ? and database = ? and plugin = ?", statement -> {
                    statement.setString(1, slotName);
                    statement.setString(2, "postgres");
                    statement.setString(3, decoder.getPostgresPluginName());
                },
                rs -> {
                    if (rs.next()) {
                        return rs.getString("confirmed_flush_lsn");
                    }
                    else {
                        fail("No replication slot info available");
                    }
                    return null;
                });
        connection.rollback();
        return lsn;
    }

    private void assertFieldAbsent(SourceRecord record, String fieldName) {
        Struct value = (Struct) ((Struct) record.value()).get(Envelope.FieldName.AFTER);
        try {
            value.get(fieldName);
            fail("field should not be present");
        }
        catch (DataException e) {
            // expected
        }
    }

    @Test
    @Disabled
    public void testStreamingPerformance() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.executeDDL("postgres_create_tables.ddl");
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        final long recordsCount = 1000000;
        final int batchSize = 1000;

        batchInsertRecords(recordsCount, batchSize);
        CompletableFuture.runAsync(() -> consumeRecords(recordsCount))
                .exceptionally(throwable -> {
                    throw new RuntimeException(throwable);
                }).get();
    }

    private void consumeRecords(long recordsCount) {
        int totalConsumedRecords = 0;
        long start = System.currentTimeMillis();
        while (totalConsumedRecords < recordsCount) {
            int consumed = super.consumeAvailableRecords(record -> {
            });
            if (consumed > 0) {
                totalConsumedRecords += consumed;
                System.out.println("consumed " + totalConsumedRecords + " records");
            }
        }
        System.out.println("total duration to ingest '" + recordsCount + "' records: " +
                Strings.duration(System.currentTimeMillis() - start));
    }

    @Test
    @Disabled
    public void testSnapshotPerformance() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.executeDDL("postgres_create_tables.ddl");
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);
        final long recordsCount = 1000000;
        final int batchSize = 1000;

        batchInsertRecords(recordsCount, batchSize).get();

        // start the connector only after we've finished inserting all the records
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        CompletableFuture.runAsync(() -> consumeRecords(recordsCount))
                .exceptionally(throwable -> {
                    throw new RuntimeException(throwable);
                }).get();
    }

    @Test
    void shouldProcessPurgedLogsWhenDownAndSnapshotNeeded() throws InterruptedException {

        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);
        // insert and verify 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        // now stop the connector
        stopConnector();
        assertNoRecordsToConsume();

        // start the connector back up and check that a new snapshot has been performed
        start(PostgresConnector.class, configBuilder
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.WHEN_NEEDED.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE).build());

        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        assertRecordsFromSnapshot(4, 1, 2, 1, 2);
    }

    @Test
    @FixFor("DBZ-1242")
    public void testEmptySchemaWarningAfterApplyingFilters() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalDatabaseSchema.class);

        TestHelper.dropAllSchemas();
        TestHelper.executeDDL("postgres_create_tables.ddl");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue())
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "my_products");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForAvailableRecords(10 * (TestHelper.waitTimeForRecords() * 5), TimeUnit.MILLISECONDS);

        stopConnector(value -> assertThat(logInterceptor.containsWarnMessage(DatabaseSchema.NO_CAPTURED_DATA_COLLECTIONS_WARNING)).isTrue());
    }

    @Test
    @FixFor("DBZ-1242")
    public void testNoEmptySchemaWarningAfterApplyingFilters() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalDatabaseSchema.class);

        TestHelper.dropAllSchemas();
        TestHelper.executeDDL("postgres_create_tables.ddl");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.getValue());

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);

        stopConnector(value -> assertThat(logInterceptor.containsWarnMessage(DatabaseSchema.NO_CAPTURED_DATA_COLLECTIONS_WARNING)).isFalse());
    }

    @Test
    @FixFor("DBZ-1436")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void testCustomPublicationNameUsed() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);

        stopConnector(value -> assertThat(logInterceptor.containsMessage("Creating new publication 'cdc' for plugin 'PGOUTPUT'")).isTrue());
        assertTrue(TestHelper.publicationExists("cdc"));
    }

    @Test
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 17, reason = "Failover slots only supported on PG 17+")
    @FixFor("DBZ-8412")
    public void shouldNotCreateFailOverSlotByDefault() {
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SLOT_NAME, "non_failover_slot")
                .with(PostgresConnectorConfig.PLUGIN_NAME, "pgoutput")
                .build());

        assertConnectorIsRunning();

        try (PostgresConnection conn = TestHelper.create()) {
            assertThat(existsAndHasExpectedFailOverState("non_failover_slot", false, conn)).isTrue();
        }

        stopConnector();
    }

    @Test
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 17, reason = "Failover slots only supported on PG 17+")
    @FixFor("DBZ-8412")
    public void shouldCreateFailOverSlot() {
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.CREATE_FAIL_OVER_SLOT, true)
                .with(PostgresConnectorConfig.SLOT_NAME, "failover_slot")
                .with(PostgresConnectorConfig.PLUGIN_NAME, "pgoutput")
                .build());

        assertConnectorIsRunning();

        try (PostgresConnection conn = TestHelper.create()) {
            assertThat(existsAndHasExpectedFailOverState("failover_slot", true, conn)).isTrue();
        }

        stopConnector();
    }

    private boolean existsAndHasExpectedFailOverState(String slotName, boolean isFailOverSlot, PostgresConnection connection) {
        try {
            return connection.queryAndMap("select failover from pg_replication_slots where slot_name = '" + slotName + "'", rs -> {
                if (!rs.next()) {
                    return false;
                }

                return rs.getBoolean(1) == isFailOverSlot;
            });
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    @FixFor("DBZ-1015")
    public void shouldRewriteIdentityKey() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1,s2")
                // rewrite key from table 'a': from {pk} to {pk, aa}
                .with(PostgresConnectorConfig.MSG_KEY_COLUMNS, "(.*)1.a:pk,aa");

        start(PostgresConnector.class, configBuilder.build());
        waitForSnapshotToBeCompleted();
        SourceRecords records = consumeRecordsByTopic(2);
        records.recordsForTopic("test_server.s1.a").forEach(record -> {
            Struct key = (Struct) record.key();
            assertThat(key.get(PK_FIELD)).isNotNull();
            assertThat(key.get("aa")).isNotNull();
        });
        records.recordsForTopic("test_server.s2.a").forEach(record -> {
            Struct key = (Struct) record.key();
            assertThat(key.get(PK_FIELD)).isNotNull();
            assertThat(key.get("pk")).isNotNull();
            assertThat(key.schema().field("aa")).isNull();
        });

        stopConnector();

    }

    @Test
    @FixFor("DBZ-1519")
    public void shouldNotIssueWarningForNoMonitoredTablesAfterApplyingFilters() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(RelationalDatabaseSchema.class);

        TestHelper.execute(SETUP_TABLES_STMT);
        TestHelper.execute(INSERT_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s2")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();

        // Start connector, verify that it does not log no captured tables warning
        start(PostgresConnector.class, config);
        waitForSnapshotToBeCompleted();
        SourceRecords records = consumeRecordsByTopic(1);
        assertThat(logInterceptor.containsMessage(DatabaseSchema.NO_CAPTURED_DATA_COLLECTIONS_WARNING)).isFalse();
        stopConnector();

        // Restart connector, verify it does not log no captured tables warning
        start(PostgresConnector.class, config);
        waitForStreamingRunning();
        assertThat(logInterceptor.containsMessage(DatabaseSchema.NO_CAPTURED_DATA_COLLECTIONS_WARNING)).isFalse();
    }

    @Test
    @FixFor("DBZ-2865")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.DECODERBUFS, reason = "Expected warning message is emitted by protobuf decoder")
    public void shouldClearDatabaseWarnings() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.execute(SETUP_TABLES_STMT);
        TestHelper.execute(INSERT_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.POLL_INTERVAL_MS, "10")
                .build();

        start(PostgresConnector.class, config);
        waitForSnapshotToBeCompleted();
        Awaitility.await().atMost(Duration.ofSeconds(TestHelper.waitTimeForRecords() * 6))
                .until(() -> logInterceptor.containsMessage("Server-side message: 'Exiting startup callback'"));
    }

    @Test
    @FixFor("DBZ-1684")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication test specifically for pgoutput")
    public void shouldCreatePublicationWhenReplicationSlotExists() throws Exception {
        // Start with a clean slate and create database objects
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.executeDDL("postgres_create_tables.ddl");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, false)
                .build();

        // Start connector with no snapshot; by default replication slot and publication should be created
        // Wait until streaming mode begins to proceed
        start(PostgresConnector.class, config);
        waitForStreamingRunning();

        // Check that publication was created
        Awaitility.await("Wait until publication is created").atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS)
                .until(TestHelper::publicationExists);

        // Stop connector, drop publication
        stopConnector();
        TestHelper.dropPublication();

        // Create log interceptor and restart the connector, should observe publication gets re-created
        final LogInterceptor interceptor = new LogInterceptor(PostgresReplicationConnection.class);
        start(PostgresConnector.class, config);
        waitForStreamingRunning();

        // Check that publication was created
        Awaitility.await("Wait until publication is created").atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS)
                .until(TestHelper::publicationExists);

        // Stop Connector and check log messages
        stopConnector(value -> {
            assertThat(interceptor.containsMessage("Creating new publication 'dbz_publication' for plugin 'PGOUTPUT'")).isTrue();
        });
    }

    @Test
    @FixFor("DBZ-1685")
    public void shouldConsumeEventsWithMaskedColumns() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with("column.mask.with.5.chars", "s2.a.bb");
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        List<SourceRecord> recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        SourceRecord record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        Struct value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("*****");
        }

        // insert and verify inserts
        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidInsert(record, PK_FIELD, 2);

        value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("*****");
        }

        // update and verify update
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidUpdate(record, PK_FIELD, 2);

        value = (Struct) record.value();
        if (value.getStruct("before") != null) {
            assertThat(value.getStruct("before").getString("bb")).isEqualTo("*****");
        }
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("*****");
        }
    }

    @Test
    @FixFor("DBZ-1692")
    public void shouldConsumeEventsWithMaskedHashedColumns() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT +
                "CREATE TABLE s2.b (pk SERIAL, bb varchar(255), PRIMARY KEY(pk));");
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with("column.mask.hash.SHA-256.with.salt.CzQMA0cB5K", "s2.a.bb, s2.b.bb");
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        List<SourceRecord> recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        SourceRecord record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        Struct value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isNull();
        }

        // insert and verify inserts
        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidInsert(record, PK_FIELD, 2);

        value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("8e68c68edbbac316dfe2");
        }

        // update and verify update
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidUpdate(record, PK_FIELD, 2);

        value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("b4d39ab0d198fb4cac8b");
        }

        // insert and verify inserts
        TestHelper.execute("INSERT INTO s2.b (bb) VALUES ('hello');");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.b"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidInsert(record, PK_FIELD, 1);

        value = (Struct) record.value();
        if (value.getStruct("before") != null) {
            assertThat(value.getStruct("before").getString("bb")).isNull();
        }
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("b4d39ab0d198fb4cac8b2f023da74f670bcaf192dcc79b5d6361b7ae6b2fafdf");
        }
    }

    @Test
    @FixFor("DBZ-1972")
    public void shouldConsumeEventsWithTruncatedColumns() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with("column.truncate.to.3.chars", "s2.a.bb");
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        List<SourceRecord> recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        SourceRecord record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidRead(record, PK_FIELD, 1);

        // insert and verify inserts
        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidInsert(record, PK_FIELD, 2);

        Struct value = (Struct) record.value();
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("tes");
        }

        // update and verify update
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics().size()).isEqualTo(1);

        recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(1);

        record = recordsForTopicS2.remove(0);
        VerifyRecord.isValidUpdate(record, PK_FIELD, 2);

        value = (Struct) record.value();
        if (value.getStruct("before") != null && value.getStruct("before").getString("bb") != null) {
            assertThat(value.getStruct("before").getString("bb")).isEqualTo("tes");
        }
        if (value.getStruct("after") != null) {
            assertThat(value.getStruct("after").getString("bb")).isEqualTo("hel");
        }
    }

    @Test
    @FixFor("DBZ-5811")
    public void shouldAckLsnOnSourceByDefault() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        stopConnector();
        final SlotState slotAfterSnapshot = getDefaultReplicationSlot();

        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        start(PostgresConnector.class, configBuilder.build());

        assertConnectorIsRunning();
        waitForStreamingRunning();

        actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);
        stopConnector();

        final SlotState slotAfterIncremental = getDefaultReplicationSlot();
        assertEquals(1, slotAfterIncremental.slotLastFlushedLsn().compareTo(slotAfterSnapshot.slotLastFlushedLsn()));
    }

    @Test
    @FixFor("DBZ-5811")
    public void shouldNotAckLsnOnSource() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);

        final SlotState slotAtTheBeginning = getDefaultReplicationSlot();

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SHOULD_FLUSH_LSN_IN_SOURCE_DB, "false")
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        stopConnector();

        final SlotState slotAfterSnapshot = getDefaultReplicationSlot();
        assertEquals(slotAtTheBeginning.slotLastFlushedLsn(), slotAfterSnapshot.slotLastFlushedLsn());

        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        start(PostgresConnector.class, configBuilder.build());

        assertConnectorIsRunning();
        waitForStreamingRunning();

        actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);
        stopConnector();

        final SlotState slotAfterIncremental = getDefaultReplicationSlot();
        assertEquals(slotAfterSnapshot.slotLastFlushedLsn(), slotAfterIncremental.slotLastFlushedLsn());
    }

    @Test
    @FixFor({ "DBZ-5811", "DBZ-9641" })
    public void shouldNotAckLsnOnSourceInManualFlushMode() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);

        final SlotState slotAtTheBeginning = getDefaultReplicationSlot();

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "manual")
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);

        stopConnector();

        final SlotState slotAfterSnapshot = getDefaultReplicationSlot();
        assertEquals(slotAtTheBeginning.slotLastFlushedLsn(), slotAfterSnapshot.slotLastFlushedLsn());

        TestHelper.execute("INSERT INTO s2.a (aa,bb) VALUES (1, 'test');");
        TestHelper.execute("UPDATE s2.a SET aa=2, bb='hello' WHERE pk=2;");

        start(PostgresConnector.class, configBuilder.build());

        assertConnectorIsRunning();
        waitForStreamingRunning();

        actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(2);
        stopConnector();

        final SlotState slotAfterIncremental = getDefaultReplicationSlot();
        assertEquals(slotAfterSnapshot.slotLastFlushedLsn(), slotAfterIncremental.slotLastFlushedLsn());
    }

    @Test
    @FixFor("DBZ-9641")
    public void shouldStartWithConnectorAndDriverMode() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.createDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "connector_and_driver")
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        // Consume snapshot records
        SourceRecords snapshotRecords = consumeRecordsByTopic(2);
        assertThat(snapshotRecords.allRecordsInOrder().size()).isEqualTo(2);

        final SlotState slotAfterSnapshot = getDefaultReplicationSlot();

        // Process streaming events
        TestHelper.execute(INSERT_STMT);
        SourceRecords streamingRecords = consumeRecordsByTopic(2);
        assertThat(streamingRecords.allRecordsInOrder().size()).isEqualTo(2);

        stopConnector();

        final SlotState slotAfterStreaming = getDefaultReplicationSlot();

        // Verify LSN advanced after processing events (connector flushes on event processing)
        assertThat(slotAfterStreaming.slotLastFlushedLsn())
                .describedAs("LSN should advance after processing events in connector_and_driver mode")
                .isGreaterThan(slotAfterSnapshot.slotLastFlushedLsn());
    }

    @Test
    @FixFor("DBZ-9641")
    public void shouldNotFlushLsnOfUnmonitoredActivityInConnectorMode() throws Exception {
        int walSenderTimeout = TestHelper.setAndGetWalSenderTimeout(2);
        TestHelper.execute(SETUP_TABLES_STMT);

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, PostgresConnectorConfig.LsnFlushMode.CONNECTOR.getValue())
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        final SlotState slotBefore = getDefaultReplicationSlot();

        Lsn preActivityServerLsn;
        try (PostgresConnection conn = TestHelper.create()) {
            long walLocation = conn.currentXLogLocation();
            preActivityServerLsn = Lsn.valueOf(walLocation);
        }
        // Generate unmonitored WAL activity
        TestHelper.execute("CHECKPOINT;");
        TestHelper.execute("SELECT pg_switch_wal();");
        TestHelper.execute("CHECKPOINT;");
        TestHelper.execute("SELECT pg_switch_wal();");

        Lsn postActivityServerLsn;
        try (PostgresConnection conn = TestHelper.create()) {
            long walLocation = conn.currentXLogLocation();
            postActivityServerLsn = Lsn.valueOf(walLocation);
        }

        Awaitility.await().atMost(waitTimeForRecords() * 2L, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS).untilAsserted(() -> {
            assertThat(postActivityServerLsn)
                    .describedAs("Physical WAL activity should have advanced the server LSN")
                    .isGreaterThan(preActivityServerLsn);
        });

        TimeUnit.SECONDS.sleep(walSenderTimeout); // Wait to ensure pgjdbc driver doesn't flush LSN
        final SlotState slotAfter = getDefaultReplicationSlot();

        logger.info("Slot Before {}, Server LSN Before {},  Slot after {}, Server LSN After {}", slotBefore.slotLastFlushedLsn(), preActivityServerLsn,
                slotAfter.slotLastFlushedLsn(), postActivityServerLsn);

        assertThat(slotAfter.slotLastFlushedLsn())
                .describedAs("LSN should not advanced due to unmonitored activity in connector mode")
                .isEqualTo(slotBefore.slotLastFlushedLsn());
        assertThat(slotAfter.slotLastFlushedLsn())
                .describedAs("Slot LSN should be behind server LSN as pgjdbc keep alive flushing is disabled")
                .isLessThan(postActivityServerLsn);

        stopConnector();
    }

    @Test
    @FixFor("DBZ-9641")
    public void shouldFlushLsnOfUnmonitoredActivityInConnectorAndDriverMode() throws Exception {
        int walSenderTimeout = TestHelper.setAndGetWalSenderTimeout(2);
        TestHelper.execute(SETUP_TABLES_STMT);

        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, PostgresConnectorConfig.LsnFlushMode.CONNECTOR_AND_DRIVER.getValue())
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        final SlotState slotBefore = getDefaultReplicationSlot();

        Lsn preActivityServerLsn;
        try (PostgresConnection conn = TestHelper.create()) {
            long walLocation = conn.currentXLogLocation();
            preActivityServerLsn = Lsn.valueOf(walLocation);
        }
        // Generate unmonitored WAL activity
        TestHelper.execute("CHECKPOINT;");
        TestHelper.execute("SELECT pg_switch_wal();");
        TestHelper.execute("CHECKPOINT;");
        TestHelper.execute("SELECT pg_switch_wal();");

        Lsn postActivityServerLsn;
        try (PostgresConnection conn = TestHelper.create()) {
            long walLocation = conn.currentXLogLocation();
            postActivityServerLsn = Lsn.valueOf(walLocation);
        }

        Awaitility.await().atMost(waitTimeForRecords() * 2L, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS).untilAsserted(() -> {
            assertThat(postActivityServerLsn)
                    .describedAs("Physical WAL activity should have advanced the server LSN")
                    .isGreaterThan(preActivityServerLsn);
        });

        Awaitility.await().atMost(walSenderTimeout, TimeUnit.SECONDS)
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    SlotState currentSlot = getDefaultReplicationSlot();
                    assertThat(currentSlot.slotLastFlushedLsn())
                            .describedAs("Slot LSN should have been advanced by pgjdbc driver flushing of unmonitored activity")
                            .isGreaterThan(slotBefore.slotLastFlushedLsn());
                });
        final SlotState slotAfter = getDefaultReplicationSlot();

        logger.info("Slot Before {}, Server LSN Before {},  Slot after {}, Server LSN After {}", slotBefore.slotLastFlushedLsn(), preActivityServerLsn,
                slotAfter.slotLastFlushedLsn(), postActivityServerLsn);

        assertThat(slotAfter.slotLastFlushedLsn())
                .describedAs("Slot LSN should match or exceed server LSN as pgjdbc keep alive flushing is enabled")
                .isGreaterThanOrEqualTo(postActivityServerLsn);

        stopConnector();
    }

    @Test
    @FixFor("debezium/dbz#1605")
    void shouldApplyLsnFlushModeHeartbeatFallbackWhenNoOpportunityForFlush() {
        PostgresConnectorConfig config = new PostgresConnectorConfig(TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, PostgresConnectorConfig.LsnFlushMode.CONNECTOR_AND_DRIVER.getValue())
                .build());

        assertThat(config.getHeartbeatInterval()).isGreaterThan(java.time.Duration.ZERO);
    }

    @Test
    @FixFor("DBZ-1292")
    @SkipWhenKafkaVersion(check = EqualityCheck.EQUAL, value = KafkaVersion.KAFKA_1XX, description = "Not compatible with Kafka 1.x")
    public void shouldOutputRecordsInCloudEventsFormat() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(CommonConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        SourceRecords snapshotRecords = consumeRecordsByTopic(2);
        List<SourceRecord> snapshot = snapshotRecords.allRecordsInOrder();

        for (SourceRecord record : snapshot) {
            CloudEventsConverterTest.shouldConvertToCloudEventsInJson(record, false);
            CloudEventsConverterTest.shouldConvertToCloudEventsInJsonWithDataAsAvro(record, false);
            CloudEventsConverterTest.shouldConvertToCloudEventsInAvro(record, "postgresql", "test_server", false);
        }

        // insert some more records and test streaming
        waitForStreamingRunning();
        TestHelper.execute(INSERT_STMT);

        // Testing.Print.enable();

        final List<SourceRecord> streaming = new ArrayList<SourceRecord>();
        Awaitility.await().atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS).until(() -> {
            // Should be BEGIN + END in case of empty tx or BEGIN + data in case of our TX
            final SourceRecords streamingRecords = consumeRecordsByTopic(2);
            final SourceRecord second = streamingRecords.allRecordsInOrder().get(1);
            if (!second.topic().endsWith(".transaction")) {
                streaming.add(second);
                return true;
            }
            return false;
        });

        // Should be DATA + END for the rest of TX
        SourceRecords streamingRecords = consumeRecordsByTopic(2);
        streaming.add(streamingRecords.allRecordsInOrder().get(0));

        for (SourceRecord record : streaming) {
            CloudEventsConverterTest.shouldConvertToCloudEventsInJson(record, true);
            CloudEventsConverterTest.shouldConvertToCloudEventsInJsonWithDataAsAvro(record, true);
            CloudEventsConverterTest.shouldConvertToCloudEventsInAvro(record, "postgresql", "test_server", true);
        }
    }

    @Test
    @FixFor("DBZ-1813")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldConfigureSubscriptionsForAllTablesByDefault() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);

        stopConnector(value -> assertTrue(
                logInterceptor.containsMessage("Creating Publication with statement 'CREATE PUBLICATION cdc FOR ALL TABLES;'") &&
                        logInterceptor.containsMessage("Creating new publication 'cdc' for plugin 'PGOUTPUT'")));
        assertTrue(TestHelper.publicationExists("cdc"));
    }

    @Test
    @FixFor("DBZ-1813")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldConfigureSubscriptionsFromTableFilters() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "public.numeric_table,public.text_table,s1.a,s2.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);

        // check the records from the snapshot
        assertRecordsFromSnapshot(2, 1, 1);

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        assertRecordsAfterInsert(2, 2, 2);

        stopConnector(value -> {
            assertTrue(logInterceptor.containsMessage(
                    "Creating Publication with statement 'CREATE PUBLICATION cdc FOR TABLE \"public\".\"numeric_table\", \"public\".\"text_table\", \"s1\".\"a\", \"s2\".\"a\";'"));
            assertTrue(logInterceptor.containsMessage("Creating new publication 'cdc' for plugin 'PGOUTPUT'"));
        });

        assertTrue(TestHelper.publicationExists("cdc"));
    }

    static Stream<Envelope.Operation> skippableOperationsForAlter() {
        return Stream.of(Envelope.Operation.CREATE, Envelope.Operation.UPDATE, Envelope.Operation.DELETE, Envelope.Operation.TRUNCATE);
    }

    @ParameterizedTest(name = "skipped.operations={0}")
    @MethodSource("skippableOperationsForAlter")
    @FixFor({ "DBZ-1970", "debezium/dbz#3201" })
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldPropagateSkippedOperationsWhenUpdatingFilteredPublication(Envelope.Operation skippedOp) throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder initialConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, skippedOp.code());

        start(PostgresConnector.class, initialConfigBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();
        consumeRecordsByTopic(1);
        stopConnector();

        // Build the expected publish value: all ops except the skipped one
        List<String> publishOps = new ArrayList<>(Arrays.asList("insert", "update", "delete", "truncate"));
        publishOps.remove(skippedOp == Envelope.Operation.CREATE ? "insert"
                : skippedOp == Envelope.Operation.UPDATE ? "update"
                        : skippedOp == Envelope.Operation.DELETE ? "delete" : "truncate");
        String expectedPublish = String.join(",", publishOps);

        Configuration.Builder updatedConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a,s2.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, skippedOp.code());

        start(PostgresConnector.class, updatedConfigBuilder.build());
        assertConnectorIsRunning();
        consumeRecordsByTopic(2);

        stopConnector(value -> assertTrue(
                logInterceptor.containsMessage(String.format(
                        "Updating Publication with statement 'ALTER PUBLICATION cdc SET TABLE \"s1\".\"a\", \"s2\".\"a\"; ALTER PUBLICATION cdc SET (publish = '%s');'",
                        expectedPublish))));

        // The statement is logged before it is executed, so check that the publication was really updated
        try (PostgresConnection connection = TestHelper.create()) {
            List<String> publishedTables = connection.queryAndMap(
                    "SELECT schemaname || '.' || tablename FROM pg_catalog.pg_publication_tables WHERE pubname = 'cdc' ORDER BY 1",
                    rs -> {
                        List<String> tables = new ArrayList<>();
                        while (rs.next()) {
                            tables.add(rs.getString(1));
                        }
                        return tables;
                    });
            assertThat(publishedTables).containsExactly("s1.a", "s2.a");
        }
        assertThat(getPublishedOperations("cdc")).isEqualTo(expectedPublish);
    }

    @ParameterizedTest(name = "skipped.operations={0}")
    @MethodSource("skippableOperationsForAlter")
    @FixFor("debezium/dbz#3201")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldUpdateFilteredPublicationWhenOnlySkippedOperationsAreSet(Envelope.Operation skippedOp) throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder initialConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, initialConfigBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();
        consumeRecordsByTopic(1);
        stopConnector();

        assertThat(getPublishedOperations("cdc")).isEqualTo("insert,update,delete,truncate");

        List<String> publishOps = new ArrayList<>(Arrays.asList("insert", "update", "delete", "truncate"));
        publishOps.remove(skippedOp == Envelope.Operation.CREATE ? "insert"
                : skippedOp == Envelope.Operation.UPDATE ? "update"
                        : skippedOp == Envelope.Operation.DELETE ? "delete" : "truncate");
        String expectedPublish = String.join(",", publishOps);

        // Only skipped.operations changes, the table include list stays the same
        Configuration.Builder updatedConfigBuilder = initialConfigBuilder
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, skippedOp.code());

        start(PostgresConnector.class, updatedConfigBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        stopConnector(value -> assertTrue(
                logInterceptor.containsMessage(String.format(
                        "Updating Publication with statement 'ALTER PUBLICATION cdc SET TABLE \"s2\".\"a\"; ALTER PUBLICATION cdc SET (publish = '%s');'",
                        expectedPublish))));

        assertThat(getPublishedOperations("cdc")).isEqualTo(expectedPublish);
    }

    @Test
    @FixFor("debezium/dbz#3201")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldResetPublishedOperationsOfFilteredPublicationWhenSkippedOperationsAreRemoved() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder initialConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, "d");

        start(PostgresConnector.class, initialConfigBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();
        consumeRecordsByTopic(1);
        stopConnector();

        assertThat(getPublishedOperations("cdc")).isEqualTo("insert,update,truncate");

        // skipped.operations is removed, the table include list stays the same
        Configuration.Builder updatedConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, updatedConfigBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        stopConnector(value -> assertTrue(logInterceptor.containsMessage(
                "Updating Publication with statement 'ALTER PUBLICATION cdc SET TABLE \"s2\".\"a\"; ALTER PUBLICATION cdc SET (publish = 'insert,update,delete,truncate');'")));

        assertThat(getPublishedOperations("cdc")).isEqualTo("insert,update,delete,truncate");
    }

    @Test
    @FixFor("debezium/dbz#3201")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldNotUpdateFilteredPublicationWhenTablesAndSkippedOperationsAreUnchanged() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, "d")
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();
        consumeRecordsByTopic(1);
        stopConnector();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        stopConnector(value -> {
            assertTrue(logInterceptor.containsMessage("Publication 'cdc' is already up to date with desired tables and published operations"));
            assertFalse(logInterceptor.containsMessage("Updating Publication with statement"));
        });

        assertThat(getPublishedOperations("cdc")).isEqualTo("insert,update,truncate");
    }

    private static String getPublishedOperations(String publicationName) throws SQLException {
        try (PostgresConnection connection = TestHelper.create()) {
            return connection.queryAndMap(
                    "SELECT concat_ws(',', CASE WHEN pubinsert THEN 'insert' END, CASE WHEN pubupdate THEN 'update' END, "
                            + "CASE WHEN pubdelete THEN 'delete' END, CASE WHEN pubtruncate THEN 'truncate' END) "
                            + "FROM pg_catalog.pg_publication WHERE pubname = '" + publicationName + "'",
                    rs -> rs.next() ? rs.getString(1) : null);
        }
    }

    @Test
    @FixFor("DBZ-1813")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldThrowWhenAutocreationIsDisabled() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SLOT_NAME, "cdc")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.DISABLED.getValue());

        DebeziumEngine.CompletionCallback cb = (boolean success, String message, Throwable error) -> {
            assertEquals(error.getClass(), ConnectException.class);
            assertEquals(error.getMessage(), "Publication autocreation is disabled, please create one and restart the connector.");
        };

        start(PostgresConnector.class, configBuilder.build(), cb);
        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);
        stopConnector();

        assertFalse(TestHelper.publicationExists("cdc"));
    }

    @Test
    @FixFor("DBZ-1813")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldProduceMessagesOnlyForConfiguredTables() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // snapshot record
        consumeRecordsByTopic(1);

        TestHelper.execute(INSERT_STMT);
        SourceRecords actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics()).hasSize(1);

        // there should be no record for s1.a
        List<SourceRecord> s1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> s2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(s1recs).isNull();
        assertThat(s2recs).hasSize(1);

        VerifyRecord.isValidInsert(s2recs.get(0), PK_FIELD, 2);
    }

    @Test
    @FixFor("DBZ-2885")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldThrowWhenTableFiltersIsEmpty() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresConnectorIT.class);

        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "nonexistent.table");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorNotRunning();
        assertTrue(logInterceptor.containsStacktraceElement("No table filters found for filtered publication cdc"));
    }

    @Test
    @FixFor("DBZ-3921")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldUpdatePublicationForConfiguredTables() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.executeDDL("postgres_create_tables.ddl");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration.Builder initalConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s2.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, initalConfigBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // snapshot record s2.a
        consumeRecordsByTopic(1);

        TestHelper.execute(INSERT_STMT);
        SourceRecords actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics()).hasSize(1);

        // there should be no record for s1.a
        List<SourceRecord> initalS1recs = actualRecords.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> initalS2recs = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(initalS1recs).isNull();
        assertThat(initalS2recs).hasSize(1);

        VerifyRecord.isValidInsert(initalS2recs.get(0), PK_FIELD, 2);

        stopConnector();

        logger.info("Connector stopped");

        // update configured tables use s1.a and no longer s2.a
        Configuration.Builder updatedConfigBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue());

        start(PostgresConnector.class, updatedConfigBuilder.build());
        assertConnectorIsRunning();

        // snapshot record s1.a
        consumeRecordsByTopic(1);

        TestHelper.execute(INSERT_STMT);
        SourceRecords actualRecordsAfterUpdate = consumeRecordsByTopic(1);
        assertThat(actualRecordsAfterUpdate.topics()).hasSize(1);

        // there should be no record for s2.a
        List<SourceRecord> afterUpdateS1recs = actualRecordsAfterUpdate.recordsForTopic(topicName("s1.a"));
        List<SourceRecord> afterUpdateS2recs = actualRecordsAfterUpdate.recordsForTopic(topicName("s2.a"));
        assertThat(afterUpdateS1recs).hasSize(1);
        assertThat(afterUpdateS2recs).isNull();
    }

    @Test
    @FixFor("DBZ-5949")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 13, reason = "Publication with 'publish_via_partition_root' parameter is supported only on Postgres 13+")
    public void shouldUpdateExistingPublicationForConfiguredPartitionedTables() throws Exception {
        String setupStmt = "DROP SCHEMA IF EXISTS s1 CASCADE;" +
                "CREATE SCHEMA s1;" +
                "CREATE TABLE s1.part (pk SERIAL, aa integer, PRIMARY KEY(pk, aa)) PARTITION BY RANGE (aa);" +
                "CREATE TABLE s1.part1 PARTITION OF s1.part FOR VALUES FROM (0) TO (500);" +
                "CREATE TABLE s1.part2 PARTITION OF s1.part FOR VALUES FROM (500) TO (1000);" +
                "INSERT INTO s1.part (pk, aa) VALUES (0, 0);";
        TestHelper.execute(setupStmt);

        TestHelper.dropPublication("cdc");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.part")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.PUBLISH_VIA_PARTITION_ROOT, "true");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        // snapshot record s1.part
        consumeRecordsByTopic(1);

        String insertStmt = "INSERT INTO s1.part (pk, aa) VALUES (1, 1);" +
                "INSERT INTO s1.part (pk, aa) VALUES (501, 501);";
        TestHelper.execute(insertStmt);
        SourceRecords actualRecords = consumeRecordsByTopic(2);
        assertThat(actualRecords.topics()).hasSize(1);

        // there should be no records for s1.part1 and s1.part2
        List<SourceRecord> recs = actualRecords.recordsForTopic(topicName("s1.part"));
        List<SourceRecord> part1recs = actualRecords.recordsForTopic(topicName("s1.part1"));
        List<SourceRecord> part2recs = actualRecords.recordsForTopic(topicName("s1.part2"));
        assertThat(recs).hasSize(2);
        assertThat(part1recs).isNull();
        assertThat(part2recs).isNull();

        VerifyRecord.isValidInsert(recs.get(0), PK_FIELD, 1);
        VerifyRecord.isValidInsert(recs.get(1), PK_FIELD, 501);
    }

    static Stream<Arguments> skippedOperationsArguments() {
        return Stream.of(
                Arguments.of(Envelope.Operation.CREATE.code(), List.of(Envelope.Operation.CREATE.code())),
                Arguments.of(Envelope.Operation.UPDATE.code(), List.of(Envelope.Operation.UPDATE.code())),
                Arguments.of(Envelope.Operation.DELETE.code(), List.of(Envelope.Operation.DELETE.code())),
                Arguments.of(Envelope.Operation.TRUNCATE.code(), List.of(Envelope.Operation.TRUNCATE.code())),
                Arguments.of(Envelope.Operation.DELETE.code() + "," + Envelope.Operation.TRUNCATE.code(),
                        List.of(Envelope.Operation.DELETE.code(), Envelope.Operation.TRUNCATE.code())));
    }

    @ParameterizedTest(name = "skipped.operations={0}")
    @MethodSource("skippedOperationsArguments")
    @FixFor("DBZ-1970")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication publish option only available for PGOUTPUT decoder")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 11, reason = "TRUNCATE events only supported in PG11+ PGOUTPUT plugin")
    void shouldNotReceiveSkippedOperationsFromPublication(String skippedOps, List<String> skippedOpCodes) throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");
        TestHelper.execute(SETUP_TABLES_STMT);

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.FILTERED.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, skippedOps)
                .with(CommonConnectorConfig.TOMBSTONES_ON_DELETE, false)
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        // SQL sequence: INSERT(c), UPDATE(u), DELETE(d), TRUNCATE(t), INSERT(c) — 5 records before skipping
        List<String> executedOps = Arrays.asList(
                Envelope.Operation.CREATE.code(),
                Envelope.Operation.UPDATE.code(),
                Envelope.Operation.DELETE.code(),
                Envelope.Operation.TRUNCATE.code(),
                Envelope.Operation.CREATE.code());

        TestHelper.execute("INSERT INTO s1.a VALUES(301, 1);");
        TestHelper.execute("UPDATE s1.a SET aa=100 WHERE pk=301;");
        TestHelper.execute("DELETE FROM s1.a WHERE pk=301;");
        TestHelper.execute("TRUNCATE TABLE s1.a;");
        TestHelper.execute("INSERT INTO s1.a VALUES(302, 2);");

        int expectedCount = (int) executedOps.stream().filter(op -> !skippedOpCodes.contains(op)).count();

        SourceRecords records = consumeRecordsByTopic(expectedCount);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.a"));

        assertThat(recordsForTopic).hasSize(expectedCount);
        recordsForTopic.forEach(record -> {
            String op = ((Struct) record.value()).getString("op");
            skippedOpCodes.forEach(skipped -> assertNotEquals(skipped, op));
        });

        assertNoRecordsToConsume();
        stopConnector();
    }

    @Test
    void shouldEmitNoEventsForSkippedCreateOperations() throws Exception {
        // Testing.Print.enable();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SKIPPED_OPERATIONS, Envelope.Operation.UPDATE.code())
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
        assertNoRecordsToConsume();

        // insert record and update it
        TestHelper.execute("INSERT into s1.a VALUES(201, 1);");
        TestHelper.execute("UPDATE s1.a SET aa=201 WHERE pk=201");
        TestHelper.execute("INSERT into s1.a VALUES(202, 2)");
        TestHelper.execute("UPDATE s1.a SET aa=202 WHERE pk=202");
        TestHelper.execute("INSERT into s1.a VALUES(203, 3)");
        TestHelper.execute("UPDATE s1.a SET aa=203 WHERE pk=203");

        SourceRecords records = consumeRecordsByTopic(3);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.a"));

        assertThat(recordsForTopic.size()).isEqualTo(3);
        assertInsert(recordsForTopic.get(0), PK_FIELD, 201);
        assertInsert(recordsForTopic.get(1), PK_FIELD, 202);
        assertInsert(recordsForTopic.get(2), PK_FIELD, 203);

        recordsForTopic.forEach(record -> {
            Struct value = (Struct) record.value();
            String op = value.getString("op");
            assertNotEquals(op, Envelope.Operation.UPDATE.code());
        });

    }

    private CompletableFuture<Void> batchInsertRecords(long recordsCount, int batchSize) {
        String insertStmt = "INSERT INTO text_table(j, jb, x, u) " +
                "VALUES ('{\"bar\": \"baz\"}'::json, '{\"bar\": \"baz\"}'::jsonb, " +
                "'<foo>bar</foo><foo>bar</foo>'::xml, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID);";
        return CompletableFuture.runAsync(() -> {
            StringBuilder stmtBuilder = new StringBuilder();
            for (int i = 0; i < recordsCount; i++) {
                stmtBuilder.append(insertStmt).append(System.lineSeparator());
                if (i > 0 && i % batchSize == 0) {
                    System.out.println("inserting batch [" + (i - batchSize) + "," + i + "]");
                    TestHelper.execute(stmtBuilder.toString());
                    stmtBuilder.delete(0, stmtBuilder.length());
                }
            }
            System.out.println("inserting batch [" + (recordsCount - batchSize) + "," + recordsCount + "]");
            TestHelper.execute(stmtBuilder.toString());
            stmtBuilder.delete(0, stmtBuilder.length());
        }).exceptionally(throwable -> {
            throw new RuntimeException(throwable);
        });
    }

    private List<Long> getSequence(SourceRecord record) {
        assertTrue(record.value() instanceof Struct);
        Struct source = ((Struct) record.value()).getStruct("source");
        String stringSequence = source.getString("sequence");
        ObjectMapper mapper = new ObjectMapper();
        try {
            // Sequence values are Strings, but they are all Longs for
            // Postgres sources.
            return Arrays.asList(mapper.readValue(stringSequence, Long[].class));
        }
        catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    @Test
    @FixFor("DBZ-2911")
    public void shouldHaveLastCommitLsn() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.getValue())
                .build());
        assertConnectorIsRunning();

        waitForAvailableRecords(100, TimeUnit.MILLISECONDS);
        assertNoRecordsToConsume();

        final int n_inserts = 3;
        for (int i = 0; i < n_inserts; ++i) {
            TestHelper.execute(INSERT_STMT);
        }

        List<SourceRecord> records = new ArrayList<>();
        Awaitility.await("Skip empty transactions and find the data").atMost(Duration.ofSeconds(TestHelper.waitTimeForRecords() * 3)).until(() -> {
            int n_transactions = 0;
            while (n_transactions < n_inserts) {
                final List<SourceRecord> candidate = consumeRecordsByTopic(2).allRecordsInOrder();
                if (candidate.get(1).topic().contains("transaction")) {
                    // empty transaction, should be skipped
                    continue;
                }
                records.addAll(candidate);
                records.addAll(consumeRecordsByTopic(2).allRecordsInOrder());
                ++n_transactions;
            }
            return true;
        });

        assertEquals(4 * n_inserts, records.size());
        List<Long> second_transaction_sequence = getSequence(records.get(5));
        assertEquals(second_transaction_sequence.size(), 2);
        assertEquals(second_transaction_sequence.get(0), getSequence(records.get(6)).get(0));

        List<Long> third_transaction_sequence = getSequence(records.get(9));
        assertEquals(third_transaction_sequence.size(), 2);
        assertEquals(third_transaction_sequence.get(0), getSequence(records.get(10)).get(0));

        // Assert the lsn of the second transaction is less than the third.
        assertTrue(second_transaction_sequence.get(1) < third_transaction_sequence.get(1));

        // Assert that the sequences of different records in the same transaction differ
        // (Fix for DBZ-3801)
        assertNotEquals(getSequence(records.get(5)), getSequence(records.get(6)));
    }

    @Test
    @FixFor("DBZ-1042")
    public void testCreateNumericReplicationSlotName() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SLOT_NAME, "12345");
        start(PostgresConnector.class, configBuilder.build());
        waitForStreamingRunning();
        assertConnectorIsRunning();
    }

    @Test
    @FixFor("DBZ-1042")
    public void testStreamingWithNumericReplicationSlotName() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SLOT_NAME, "12345");
        start(PostgresConnector.class, configBuilder.build());
        waitForStreamingRunning();
        assertConnectorIsRunning();

        // insert records
        TestHelper.execute("INSERT into s1.a VALUES(201, 1)");
        TestHelper.execute("INSERT into s1.a VALUES(202, 2)");
        TestHelper.execute("INSERT into s1.a VALUES(203, 3)");

        SourceRecords records = consumeRecordsByTopic(5);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.a"));

        assertThat(recordsForTopic.size()).isEqualTo(4);
        assertInsert(recordsForTopic.get(1), PK_FIELD, 201);
        assertInsert(recordsForTopic.get(2), PK_FIELD, 202);
        assertInsert(recordsForTopic.get(3), PK_FIELD, 203);
    }

    @Test
    @FixFor("DBZ-1331")
    public void shouldCreateEnumSchemaWithLogicalOrder() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig().build();
        start(PostgresConnector.class, config);
        waitForStreamingRunning();
        assertConnectorIsRunning();

        waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);

        TestHelper.execute("CREATE TYPE enum8684 as enum ('c','a','b')");
        TestHelper.execute("CREATE TABLE s1.enum_table (pk SERIAL, data enum8684, primary key (pk))");
        TestHelper.execute("INSERT INTO s1.enum_table (pk,data) values (1, 'a'::enum8684)");

        SourceRecords records = consumeRecordsByTopic(1);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.enum_table"));

        assertThat(recordsForTopic).hasSize(1);
        assertInsert(recordsForTopic.get(0), PK_FIELD, 1);

        String allowedEnumValues = recordsForTopic.get(0).valueSchema().field("after").schema().field("data").schema().parameters().get("allowed");
        assertThat(allowedEnumValues).isEqualTo("c,a,b");
    }

    @Test
    @FixFor("debezium/dbz#2771")
    public void shouldPreserveNullElementsInEnumArray() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        // Create the enum type, table, and a row BEFORE the connector starts, so it is captured by the snapshot.
        TestHelper.execute("CREATE TYPE enum2771 AS ENUM ('plain', 'other', '')");
        TestHelper.execute("CREATE TABLE s1.enum_array_table (pk SERIAL, v enum2771[], primary key (pk))");
        TestHelper.execute("INSERT INTO s1.enum_array_table (pk, v) VALUES (1, ARRAY['plain'::enum2771, NULL])");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.enum_array_table")
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        // Snapshot phase: the pre-existing row must preserve its NULL element.
        SourceRecords snapshotRecords = consumeRecordsByTopic(1);
        List<SourceRecord> snapshotForTopic = snapshotRecords.recordsForTopic(topicName("s1.enum_array_table"));
        assertThat(snapshotForTopic).hasSize(1);
        Struct snapshotAfter = ((Struct) snapshotForTopic.get(0).value()).getStruct("after");
        assertThat(snapshotAfter.schema().field("v").schema().valueSchema().isOptional()).isTrue();
        assertThat(snapshotAfter.<Object> getArray("v")).containsExactly("plain", null);

        // Streaming phase: a newly inserted row must also preserve its NULL element.
        waitForStreamingRunning();
        TestHelper.execute("INSERT INTO s1.enum_array_table (pk, v) VALUES (2, ARRAY['other'::enum2771, NULL])");

        SourceRecords streamRecords = consumeRecordsByTopic(1);
        List<SourceRecord> streamForTopic = streamRecords.recordsForTopic(topicName("s1.enum_array_table"));
        assertThat(streamForTopic).hasSize(1);
        SourceRecord streamRecord = streamForTopic.get(0);
        assertInsert(streamRecord, PK_FIELD, 2);
        Struct streamAfter = ((Struct) streamRecord.value()).getStruct("after");
        assertThat(streamAfter.schema().field("v").schema().valueSchema().isOptional()).isTrue();
        assertThat(streamAfter.<Object> getArray("v")).containsExactly("other", null);
    }

    @Test
    @FixFor("debezium/dbz#2770")
    public void shouldPreserveNullElementsInLtreeArray() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        TestHelper.execute("CREATE EXTENSION IF NOT EXISTS ltree");
        TestHelper.execute("CREATE TABLE s1.ltree_array_table (pk SERIAL, v ltree[], primary key (pk))");
        TestHelper.execute("INSERT INTO s1.ltree_array_table (pk, v) VALUES (1, ARRAY['Top.A'::ltree, NULL])");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.ltree_array_table")
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        SourceRecords snapshotRecords = consumeRecordsByTopic(1);
        List<SourceRecord> snapshotForTopic = snapshotRecords.recordsForTopic(topicName("s1.ltree_array_table"));
        assertThat(snapshotForTopic).hasSize(1);
        Struct snapshotAfter = ((Struct) snapshotForTopic.get(0).value()).getStruct("after");
        assertThat(snapshotAfter.schema().field("v").schema().valueSchema().isOptional()).isTrue();
        assertThat(snapshotAfter.<Object> getArray("v")).containsExactly("Top.A", null);

        waitForStreamingRunning();
        TestHelper.execute("INSERT INTO s1.ltree_array_table (pk, v) VALUES (2, ARRAY['Top.B'::ltree, NULL])");
        SourceRecords streamRecords = consumeRecordsByTopic(1);
        List<SourceRecord> streamForTopic = streamRecords.recordsForTopic(topicName("s1.ltree_array_table"));
        assertThat(streamForTopic).hasSize(1);
        SourceRecord streamRecord = streamForTopic.get(0);
        assertInsert(streamRecord, PK_FIELD, 2);
        Struct streamAfter = ((Struct) streamRecord.value()).getStruct("after");
        assertThat(streamAfter.schema().field("v").schema().valueSchema().isOptional()).isTrue();
        assertThat(streamAfter.<Object> getArray("v")).containsExactly("Top.B", null);
    }

    @Test
    @FixFor("debezium/dbz#2772")
    public void shouldPreserveEmptyVarbitValue() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        TestHelper.execute("CREATE TABLE s1.varbit_table (pk SERIAL, v varbit(1), primary key (pk))");
        TestHelper.execute("INSERT INTO s1.varbit_table (pk, v) VALUES (1, B'')");
        TestHelper.execute("INSERT INTO s1.varbit_table (pk, v) VALUES (2, B'1')");

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.varbit_table")
                .build();
        start(PostgresConnector.class, config);
        assertConnectorIsRunning();

        SourceRecords records = consumeRecordsByTopic(2);
        List<SourceRecord> recs = records.recordsForTopic(topicName("s1.varbit_table"));
        assertThat(recs).hasSize(2);

        // empty B'' must be preserved as empty bytes, not NULL (the bug)
        assertThat(((Struct) recs.get(0).value()).getStruct("after").get("v")).isEqualTo(new byte[]{});
        assertThat(((Struct) recs.get(1).value()).getStruct("after").get("v")).isEqualTo(new byte[]{ 1 });
    }

    @Test
    @FixFor("DBZ-5204")
    public void testShouldNotCloseConnectionFetchingMetadataWithNewDataTypes() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        Configuration config = TestHelper.defaultConfig().build();
        start(PostgresConnector.class, config);
        waitForStreamingRunning();
        assertConnectorIsRunning();

        waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);

        TestHelper.execute("CREATE TYPE enum5204 as enum ('V1','V2')");
        TestHelper.execute("CREATE TABLE s1.c (pk SERIAL, data enum5204, primary key (pk))");
        TestHelper.execute("INSERT INTO s1.c (pk,data) values (1, 'V1'::enum5204)");

        SourceRecords records = consumeRecordsByTopic(1);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.c"));

        assertThat(recordsForTopic).hasSize(1);
        assertInsert(recordsForTopic.get(0), PK_FIELD, 1);
        System.out.println(recordsForTopic.get(0));
    }

    @Test
    @FixFor("DBZ-5295")
    public void shouldReselectToastColumnsOnPrimaryKeyChange() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);

        final String toastValue1 = RandomStringUtils.randomAlphanumeric(10000);
        final String toastValue2 = RandomStringUtils.randomAlphanumeric(10000);

        TestHelper.execute("CREATE TABLE s1.dbz5295 (pk serial, data text, data2 text, primary key(pk));");
        TestHelper.execute("ALTER TABLE s1.dbz5295 REPLICA IDENTITY FULL;");
        TestHelper.execute("INSERT INTO s1.dbz5295 (pk,data,data2) values (1,'" + toastValue1 + "','" + toastValue2 + "');");

        Configuration config = TestHelper.defaultConfig().build();
        start(PostgresConnector.class, config);
        waitForStreamingRunning();

        SourceRecords records = consumeRecordsByTopic(1);
        List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.dbz5295"));
        assertThat(recordsForTopic).hasSize(1);

        SourceRecord record = recordsForTopic.get(0);
        Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("pk")).isEqualTo(1);
        assertThat(after.get("data")).isEqualTo(toastValue1);
        assertThat(after.get("data2")).isEqualTo(toastValue2);

        TestHelper.execute("UPDATE s1.dbz5295 SET pk = 2 WHERE pk = 1;");

        // The update of the primary key causes a DELETE and a CREATE, mingled with a TOMBSTONE
        records = consumeRecordsByTopic(3);
        recordsForTopic = records.recordsForTopic(topicName("s1.dbz5295"));
        assertThat(recordsForTopic).hasSize(3);

        // First event: DELETE
        record = recordsForTopic.get(0);
        VerifyRecord.isValidDelete(record, "pk", 1);
        after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after).isNull();

        // Second event: TOMBSTONE
        record = recordsForTopic.get(1);
        VerifyRecord.isValidTombstone(record);

        // Third event: CREATE
        record = recordsForTopic.get(2);
        VerifyRecord.isValidInsert(record, "pk", 2);
        after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("pk")).isEqualTo(2);
        assertThat(after.get("data")).isEqualTo(toastValue1);
        assertThat(after.get("data2")).isEqualTo(toastValue2);
    }

    @Test
    @FixFor("DBZ-5783")
    public void shouldSuppressLoggingOptionalOfExcludedColumns() throws Exception {
        TestHelper.execute(CREATE_TABLES_STMT);
        TestHelper.execute("CREATE TABLE s1.dbz5783 (id SERIAL not null, data text, PRIMARY KEY(id));");

        final LogInterceptor logInterceptor = new LogInterceptor(PgOutputMessageDecoder.class);

        Configuration config = TestHelper.defaultConfig()
                .with("column.exclude.list", "s1.dbz5783.data")
                .build();
        start(PostgresConnector.class, config);

        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO s1.dbz5783 (data) values ('test');");

        final SourceRecords records = consumeRecordsByTopic(1);
        final List<SourceRecord> recordsForTopic = records.recordsForTopic(topicName("s1.dbz5783"));

        assertThat(recordsForTopic).hasSize(1);
        assertThat(recordsForTopic.get(0).valueSchema().field("after").schema().field("data")).isNull();
        assertThat(logInterceptor.containsMessage("Column 'data' optionality could not be determined, defaulting to true")).isFalse();
    }

    @Test
    @FixFor("DBZ-5739")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 11, reason = "This needs pg_replication_slot_advance which is supported only on Postgres 11+")
    public void shouldStopConnectorOnSlotRecreation() throws InterruptedException {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresConnectorIT.class);

        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL_ONLY.name())
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        consumeRecordsByTopic(1);

        stopConnector();
        assertConnectorNotRunning();

        TestHelper.execute(INSERT_STMT);

        configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SLOT_SEEK_TO_KNOWN_OFFSET, Boolean.TRUE);

        start(PostgresConnector.class, configBuilder.build());
        Awaitility.await().atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .until(() -> logInterceptor.containsErrorMessage("but this is no longer available on the server"));
        assertConnectorNotRunning();
    }

    @Test
    @FixFor("DBZ-5739")
    @SkipWhenDatabaseVersion(check = EqualityCheck.GREATER_THAN_OR_EQUAL, major = 11, reason = "This pg_replication_slot_advance is not present Postgres 10")
    public void shouldSeekToCorrectOffset() throws InterruptedException {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        TestHelper.execute(SETUP_TABLES_STMT);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        consumeRecordsByTopic(1);

        stopConnector();
        assertConnectorNotRunning();

        TestHelper.execute(INSERT_STMT);

        configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.SLOT_SEEK_TO_KNOWN_OFFSET, Boolean.TRUE);

        start(PostgresConnector.class, configBuilder.build());
        consumeRecordsByTopic(1);
        assertConnectorIsRunning();

        Awaitility.await().atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .until(() -> logInterceptor
                        .containsMessage("Postgres server doesn't support the command pg_replication_slot_advance(). Not seeking to last known offset."));
    }

    @Test
    @FixFor("DBZ-9688")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 11, reason = "pg_replication_slot_advance needed to manually advance slot")
    public void shouldAdvanceOffsetToSlotWithTrustSlotStrategy() throws Exception {
        startAndAdvanceSlotPastOffset();

        // Restart with TRUST_SLOT strategy - should jump to slot position
        final Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY, "trust_slot");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();
    }

    @Test
    @FixFor("debezium/dbz#1337")
    public void shouldWarnWhenSlotIsAheadOfOffset() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);

        startAndAdvanceSlotPastOffset();

        // Restart with the default strategy, which keeps using the stored offset
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .build());
        assertConnectorIsRunning();

        Awaitility.await()
                .atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS)
                .until(() -> logInterceptor.containsWarnMessage("which is past the stored offset LSN"));
    }

    @Test
    @FixFor("debezium/dbz#1337")
    public void shouldNotWarnWhenSlotIsAheadOfOffsetWithTrustSlotStrategy() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);
        final LogInterceptor streamingInterceptor = new LogInterceptor(PostgresStreamingChangeEventSource.class);

        startAndAdvanceSlotPastOffset();

        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY, "trust_slot")
                .build());
        assertConnectorIsRunning();

        // The mismatch check runs before the replication stream is started
        Awaitility.await()
                .atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS)
                .until(() -> streamingInterceptor.containsMessage("Searching for WAL resume position")
                        || streamingInterceptor.containsMessage("Processing messages"));
        assertThat(logInterceptor.containsWarnMessage("which is past the stored offset LSN")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1337")
    public void shouldNotWarnWhenSlotIsAheadOfOffsetWithDriverKeepaliveFlush() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(PostgresReplicationConnection.class);
        final LogInterceptor streamingInterceptor = new LogInterceptor(PostgresStreamingChangeEventSource.class);

        startAndAdvanceSlotPastOffset();

        // With driver keepalive flushing the slot is expected to move past the stored offset while idle
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, PostgresConnectorConfig.LsnFlushMode.CONNECTOR_AND_DRIVER.getValue())
                .build());
        assertConnectorIsRunning();

        Awaitility.await()
                .atMost(TestHelper.waitTimeForRecords(), TimeUnit.SECONDS)
                .until(() -> streamingInterceptor.containsMessage("Searching for WAL resume position")
                        || streamingInterceptor.containsMessage("Processing messages"));
        assertThat(logInterceptor.containsWarnMessage("which is past the stored offset LSN")).isFalse();
    }

    @Test
    @FixFor("DBZ-9688")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 11, reason = "pg_replication_slot_advance needed to test slot advancement")
    public void shouldSyncToGreaterLsnWithTrustGreaterLsnStrategy() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);

        // PART 1: Test offset > slot (should advance slot like TRUST_OFFSET)
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "manual"); // Prevent automatic slot flush

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        consumeRecordsByTopic(1);

        // Insert, process the record, and stop connector. With automatic flush disabled, this will create offset > slot scenario
        TestHelper.execute(INSERT_STMT);
        consumeRecordsByTopic(1);
        stopConnector();
        assertConnectorNotRunning();

        SlotState slotBeforeRestart = getDefaultReplicationSlot();

        // Restart with TRUST_GREATER_LSN - should advance slot to offset (choosing max)
        configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY, "trust_greater_lsn")
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "connector_and_driver");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();

        Awaitility.await()
                .alias("Wait for slot to advance after restart with trust_greater_lsn")
                .atMost(TestHelper.waitTimeForRecords() * 2L, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    SlotState slotAfterRestart = getDefaultReplicationSlot();
                    assertThat(slotAfterRestart.slotLastFlushedLsn())
                            .describedAs("TRUST_GREATER_LSN should advance slot to offset when offset > slot")
                            .isGreaterThan(slotBeforeRestart.slotLastFlushedLsn());
                });

        SlotState slotAfterRestart = getDefaultReplicationSlot();
        logger.info("Slot Before {}, Slot after {}", slotBeforeRestart.slotLastFlushedLsn(), slotAfterRestart.slotLastFlushedLsn());

        stopConnector();
        assertConnectorNotRunning();

        // PART 2: Test slot > offset (should advance offset like TRUST_SLOT)
        // Manually advance the replication slot ahead of the stored offset
        TestHelper.execute(INSERT_STMT);
        try (PostgresConnection connection = TestHelper.create()) {
            connection.execute(String.format(
                    "SELECT pg_replication_slot_advance('%s', pg_current_wal_lsn())",
                    ReplicationConnection.Builder.DEFAULT_SLOT_NAME));
        }

        SlotState slotAfterManualAdvance = getDefaultReplicationSlot();
        assertThat(slotAfterManualAdvance.slotLastFlushedLsn())
                .describedAs("Slot should be manually advanced ahead")
                .isGreaterThan(slotAfterRestart.slotLastFlushedLsn());

        Awaitility.await()
                .alias("Wait to ensure slot is no longer active before restarting connector")
                .atMost(TestHelper.waitTimeForRecords() * 2L, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .until(() -> {
                    SlotState currentSlot = getDefaultReplicationSlot();
                    return !currentSlot.slotIsActive();
                });

        // Restart with TRUST_GREATER_LSN again - should now advance offset to slot (choosing max)
        configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY, "trust_greater_lsn")
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "connector_and_driver");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning();
    }

    @Test
    @FixFor("DBZ-5852")
    public void shouldInvokeSnapshotterAbortedMethod() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        // insert another set of rows so we can stop at certain point
        String setupStmt = SETUP_TABLES_STMT + INSERT_STMT + INSERT_STMT + INSERT_STMT;
        TestHelper.execute(setupStmt);

        TestHelper.execute(
                "CREATE TABLE s1.lifecycle_state (hook text, state text, PRIMARY KEY(hook));");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 1)
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, 2)
                .with(PostgresConnectorConfig.MAX_RETRIES, 1)
                .with(PostgresConnectorConfig.POLL_INTERVAL_MS, 60 * 1000)
                .with(PostgresConnectorConfig.SNAPSHOT_FETCH_SIZE, 1)
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .with(PostgresConnectorConfig.SNAPSHOT_MODE_CUSTOM_NAME, CustomLifecycleHookTestSnapshot.class.getName())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE);

        DebeziumEngine.CompletionCallback completionCallback = (success, message, error) -> {
            if (error != null) {
                latch.countDown();
            }
            else {
                fail("A controlled exception was expected....");
            }
        };

        start(PostgresConnector.class, configBuilder.build(), completionCallback, stopOnPKPredicate(1));

        // wait until we know we've raised the exception at startup AND the engine has been shutdown
        if (!latch.await(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)) {
            fail("did not reach stop condition in time");
        }

        try (PostgresConnection connection = TestHelper.create()) {
            List<String> snapshotCompleteState = connection.queryAndMap(
                    "SELECT state FROM s1.lifecycle_state WHERE hook like 'snapshotComplete'",
                    rs -> {
                        final List<String> ret = new ArrayList<>();
                        while (rs.next()) {
                            ret.add(rs.getString(1));
                        }
                        return ret;
                    });
            assertEquals(Collections.singletonList("aborted"), snapshotCompleteState);
        }
    }

    @Test
    @FixFor("DBZ-6249")
    public void shouldThrowRightExceptionWhenNoCustomSnapshotClassProvided() {
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicReference<String> message = new AtomicReference<>();
        AtomicReference<Boolean> status = new AtomicReference<>();

        AtomicBoolean finished = new AtomicBoolean(false);

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.CUSTOM.getValue())
                .build();
        start(PostgresConnector.class, config, (success, msg, err) -> {
            error.set(err);
            message.set(msg);
            status.set(success);
            finished.set(true);
        });
        Awaitility.await()
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .until(() -> finished.get());
        assertThat(status.get()).isFalse();
        assertNotNull(error.get());
        assertThat(error.get()).isInstanceOf(DebeziumException.class);
        assertThat(message.get()).contains("snapshot.mode.custom.name cannot be empty when snapshot.mode 'custom' is defined");
    }

    @Test
    @FixFor("DBZ-5917")
    public void shouldIncludeTableWithBackSlashInName() throws Exception {
        String setupStmt = "DROP SCHEMA IF EXISTS s1 CASCADE;" +
                "CREATE SCHEMA s1;" +
                "CREATE TABLE s1.\"back\\slash\" (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" +
                "CREATE TABLE s1.another_table (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" + // we need some excluded table to reproduce the issue
                "INSERT INTO s1.\"back\\slash\" (aa, bb) VALUES (1, 1);" +
                "INSERT INTO s1.\"back\\slash\" (aa, bb) VALUES (2, 2);";
        TestHelper.execute(setupStmt);
        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.back\\\\slash");

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        TestHelper.execute("INSERT INTO s1.\"back\\slash\" (aa, bb) VALUES (3, 3);");

        final int EXPECTED_RECORDS = 3; // 2 from snapshot, 1 from streaming
        SourceRecords actualRecords = consumeRecordsByTopic(EXPECTED_RECORDS);
        List<SourceRecord> records = actualRecords.recordsForTopic(topicName("s1.back_slash"));
        assertThat(records.size()).isEqualTo(EXPECTED_RECORDS);
        AtomicInteger pkValue = new AtomicInteger(1);
        records.forEach(record -> {
            if (pkValue.get() <= 2) {
                VerifyRecord.isValidRead(record, PK_FIELD, pkValue.getAndIncrement());
            }
            else {
                VerifyRecord.isValidInsert(record, PK_FIELD, pkValue.getAndIncrement());
            }
        });
    }

    @Test
    @FixFor("DBZ-9305")
    public void shouldStreamSuccessfullyWithSchemasWithUnderscores() throws Exception {
        try {
            String setupStmt = "DROP SCHEMA IF EXISTS test_ CASCADE;" +
                    "DROP SCHEMA IF EXISTS test1 CASCADE;" +
                    "CREATE SCHEMA test_;" +
                    "CREATE SCHEMA test1;" +
                    "CREATE TABLE test_.tab (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" +
                    "CREATE TABLE test1.tab (pk SERIAL, aa integer, bb integer, PRIMARY KEY(pk));" +
                    "INSERT INTO test_.tab (aa, bb) VALUES (1, 1);" +
                    "INSERT INTO test1.tab (aa, bb) VALUES (2, 2);";
            TestHelper.execute(setupStmt);
            Configuration.Builder configBuilder = TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                    .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "test_.tab");

            start(PostgresConnector.class, configBuilder.build());
            assertConnectorIsRunning();

            TestHelper.execute("INSERT INTO test_.tab (aa, bb) VALUES (3, 3);");
            TestHelper.execute("INSERT INTO test1.tab (aa, bb) VALUES (4, 4);");

            final int EXPECTED_RECORDS = 2; // 1 from snapshot, 1 from streaming
            SourceRecords actualRecords = consumeRecordsByTopic(EXPECTED_RECORDS);
            List<SourceRecord> records = actualRecords.recordsForTopic(topicName("test_.tab"));
            assertThat(records.size()).isEqualTo(EXPECTED_RECORDS);
            AtomicInteger pkValue = new AtomicInteger(1);
            records.forEach(System.out::println);

            assertNoRecordsToConsume();

            stopConnector();
        }
        finally {
            TestHelper.execute("DROP SCHEMA IF EXISTS test_ CASCADE;");
            TestHelper.execute("DROP SCHEMA IF EXISTS test1 CASCADE;");
        }
    }

    @Test
    @FixFor("DBZ-6076")
    public void shouldAddNewFieldToSourceInfo() throws InterruptedException {
        TestHelper.execute(
                "DROP TABLE IF EXISTS s1.DBZ6076;",
                "CREATE SCHEMA IF NOT EXISTS s1;",
                "CREATE TABLE s1.DBZ6076 (pk SERIAL, aa integer, PRIMARY KEY(pk));",
                "INSERT INTO s1.DBZ6076 (aa) VALUES (1);");
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.DBZ6076")
                .with(PostgresConnectorConfig.SOURCE_INFO_STRUCT_MAKER, CustomPostgresSourceInfoStructMaker.class.getName())
                .build());
        assertConnectorIsRunning();

        // check records from snapshot
        SourceRecords actualRecords = consumeRecordsByTopic(1);
        actualRecords.forEach(sourceRecord -> {
            assertTrue(sourceRecord.value() instanceof Struct);
            Struct source = ((Struct) sourceRecord.value()).getStruct("source");
            assertEquals("newFieldValue", source.getString("newField"));
        });

        // insert 2 new records
        TestHelper.execute("INSERT INTO s1.DBZ6076 (aa) VALUES (2);");
        // check records from streaming
        actualRecords = consumeRecordsByTopic(1);
        actualRecords.forEach(sourceRecord -> {
            assertTrue(sourceRecord.value() instanceof Struct);
            Struct source = ((Struct) sourceRecord.value()).getStruct("source");
            assertEquals("newFieldValue", source.getString("newField"));
        });
    }

    @Test
    @FixFor("DBZ-6076")
    public void shouldUseDefaultSourceInfoStructMaker() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .build());
        assertConnectorIsRunning();

        // check records from snapshot
        SourceRecords actualRecords = consumeRecordsByTopic(2);
        actualRecords.forEach(sourceRecord -> {
            assertTrue(sourceRecord.value() instanceof Struct);
            Struct source = ((Struct) sourceRecord.value()).getStruct("source");
            assertEquals("io.debezium.connector.postgresql.Source", source.schema().name()); // each connector have different schema name.
            assertNotNull(source.getInt64(SourceInfo.LSN_KEY));
        });

        // insert 2 new records
        TestHelper.execute(INSERT_STMT);
        // check records from streaming
        actualRecords = consumeRecordsByTopic(2);
        actualRecords.forEach(sourceRecord -> {
            assertTrue(sourceRecord.value() instanceof Struct);
            Struct source = ((Struct) sourceRecord.value()).getStruct("source");
            assertEquals("io.debezium.connector.postgresql.Source", source.schema().name());
            assertNotNull(source.getInt64(SourceInfo.LSN_KEY));
        });
    }

    @Test
    void shouldFailWhenReadOnlyIsNotSupported() throws InterruptedException {
        TestHelper.execute(SETUP_TABLES_STMT);

        final var databaseVersion = new PostgresDatabaseVersionResolver().getVersion();
        final var completionStatus = new AtomicReference<Boolean>();
        final var completionError = new AtomicReference<Throwable>();

        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.READ_ONLY_CONNECTION, true)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.a,s2.a")
                .build(), (success, message, error) -> {
                    completionError.set(error);
                    completionStatus.set(success);
                });

        if (databaseVersion.isLessThan(13, 0, 0)) {
            assertThat(completionStatus.get()).isFalse();
            assertThat(completionError.get())
                    .isInstanceOf(DebeziumException.class)
                    .hasMessageContaining("Read only is not supported for version minor to 13");
        }
        else {
            waitForStreamingRunning();

            final var records = consumeRecordsByTopic(2);
            assertThat(records.allRecordsInOrder()).hasSize(2);
            assertThat(records.topics()).hasSize(2);

            stopConnector();
            assertThat(completionStatus.get()).isTrue();
            assertThat(completionError.get()).isNull();
        }
    }

    @Test
    @FixFor("DBZ-8156")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldProduceOnlyLogicalDecodingMessages() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.NO_TABLES.getValue());

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        TestHelper.execute("SELECT pg_logical_emit_message(false, 'foo', '{}');");
        SourceRecords actualRecords = consumeRecordsByTopic(1);
        assertThat(actualRecords.topics()).hasSize(1);

        List<SourceRecord> logicalDecodingMessages = actualRecords.recordsForTopic(topicName("message"));
        assertThat(logicalDecodingMessages).hasSize(1);
        logicalDecodingMessages.forEach(sourceRecord -> {
            assertTrue(sourceRecord.value() instanceof Struct);
            assertEquals("m", ((Struct) sourceRecord.value()).getString("op"));

            Struct message = ((Struct) sourceRecord.value()).getStruct("message");
            assertEquals("foo", message.getString("prefix"));
            assertEquals("{}", new String(message.getBytes("content")));
        });
    }

    @Test
    @FixFor("debezium/dbz#2004")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Publication configuration only valid for PGOUTPUT decoder")
    public void shouldNotReemitConsumedLogicalMessageAfterRestart() throws Exception {
        // The issue only occurred for transactional logical messages, where the first
        // parameter of pg_logical_emit_message() is set to true.
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication("cdc");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PUBLICATION_NAME, "cdc")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.NO_TABLES.getValue());

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted();

        TestHelper.execute("BEGIN; SELECT pg_logical_emit_message(true, 'foo', 'msg1'); COMMIT;");
        SourceRecords records = consumeRecordsByTopic(1);
        assertThat(records.allRecordsInOrder().size()).isEqualTo(1);

        TestHelper.execute("BEGIN; SELECT pg_logical_emit_message(true, 'foo', 'msg2'); COMMIT;");
        SourceRecords recordsBeforeRestart = consumeRecordsByTopic(1);
        assertThat(recordsBeforeRestart.allRecordsInOrder().size()).isEqualTo(1);

        stopConnector();
        assertConnectorNotRunning();

        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        // Since 'msg2' has been already consumed before restart, verify that no records can
        // be consumed after restart.
        // Note consumeRecordsByTopic(1) is expected to return due to consumer timeout rather
        // than receiving a record.
        SourceRecords recordsAfterRestart = consumeRecordsByTopic(1);
        assertThat(recordsAfterRestart.allRecordsInOrder().size()).isEqualTo(0);
    }

    @Test
    @FixFor("debezium/dbz#2894")
    void shouldNotEmitRowAlreadyProcessedAtStoredLsnAgain() throws Exception {
        // The decoderbufs plugin reports the BEGIN of a transaction and the rows of a COPY at the
        // same LSN, so a restart in the middle of such a transaction replays the BEGIN together
        // with the rows that were already processed. The BEGIN is not an event
        // lsn_events_processed counts, so it must not use up one of the skips that are reserved
        // for the rows which were already processed.
        TestHelper.execute(
                "DROP SCHEMA IF EXISTS s1 CASCADE;",
                "CREATE SCHEMA s1;",
                "CREATE TABLE s1.copy_tbl (pk integer PRIMARY KEY, aa integer);");

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.LSN_FLUSH_MODE, LsnFlushMode.MANUAL.getValue())
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.copy_tbl");

        // The connector is stopped when the third row arrives, so that the stored offset describes
        // the two rows which were already processed.
        CountDownLatch latch = new CountDownLatch(1);
        DebeziumEngine.CompletionCallback completionCallback = (success, message, error) -> {
            if (error != null) {
                latch.countDown();
            }
            else {
                fail("A controlled exception was expected....");
            }
        };
        start(PostgresConnector.class, configBuilder.build(), completionCallback, stopOnPKPredicate(3));
        waitForStreamingRunning();

        // The three rows are copied in one transaction, so that they share the LSN with the BEGIN.
        try (PostgresConnection connection = TestHelper.create()) {
            final CopyManager copyManager = connection.connection().unwrap(PGConnection.class).getCopyAPI();
            copyManager.copyIn("COPY s1.copy_tbl (pk, aa) FROM STDIN WITH (FORMAT csv)", new StringReader("1,1\n2,2\n3,3\n"));
        }

        // wait until we know we've raised the exception AND the engine has been shutdown
        if (!latch.await(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)) {
            fail("did not reach stop condition in time");
        }
        assertConnectorNotRunning();
        // just drain all the records
        consumeAvailableRecords(record -> {
        });
        // stop the engine altogether
        stopConnector();
        // make sure there are no records to consume
        assertNoRecordsToConsume();

        // start the connector back up, it resumes from the stored offset and replays the transaction
        start(PostgresConnector.class, configBuilder.build());
        assertConnectorIsRunning();

        // Only the row that was not processed before may be emitted again. Note consumeRecordsByTopic(2)
        // is expected to return due to consumer timeout rather than receiving a second record.
        SourceRecords recordsAfterRestart = consumeRecordsByTopic(2);
        assertThat(recordsAfterRestart.allRecordsInOrder()).hasSize(1);
        final Struct value = (Struct) recordsAfterRestart.allRecordsInOrder().get(0).value();
        assertThat(value.getStruct("after").getInt32("pk")).isEqualTo(3);
    }

    /**
     * Postgres override for getting TX ID, as due to DBZ-5329 Postgres TX ID is in form of {@code txId:LSN}.
     */
    @Override
    protected String getTxId(Struct value) {
        final String txId = value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_ID_KEY);
        return Arrays.stream(txId.split(":")).findFirst().get();
    }

    private Predicate<SourceRecord> stopOnPKPredicate(int pkValue) {
        return record -> {
            Struct key = (Struct) record.key();
            return ((Integer) key.get(PK_FIELD)) == pkValue;
        };
    }

    private void assertRecordsFromSnapshot(int expectedCount, int... pks) throws InterruptedException {
        SourceRecords actualRecords = consumeRecordsByTopic(expectedCount);
        assertThat(actualRecords.allRecordsInOrder().size()).isEqualTo(expectedCount);

        // we have 2 schemas/topics that we expect
        int expectedCountPerSchema = expectedCount / 2;

        List<SourceRecord> recordsForTopicS1 = actualRecords.recordsForTopic(topicName("s1.a"));
        assertThat(recordsForTopicS1.size()).isEqualTo(expectedCountPerSchema);
        IntStream.range(0, expectedCountPerSchema)
                .forEach(i -> VerifyRecord.isValidRead(recordsForTopicS1.remove(0), PK_FIELD, pks[i]));

        List<SourceRecord> recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(expectedCountPerSchema);
        IntStream.range(0, expectedCountPerSchema)
                .forEach(i -> VerifyRecord.isValidRead(recordsForTopicS2.remove(0), PK_FIELD, pks[i + expectedCountPerSchema]));
    }

    private void assertRecordsAfterInsert(int expectedCount, int... pks) throws InterruptedException {
        SourceRecords actualRecords = consumeRecordsByTopic(expectedCount);
        assertThat(actualRecords.topics().size()).isEqualTo(expectedCount);

        // we have 2 schemas
        int expectedCountPerSchema = expectedCount / 2;

        List<SourceRecord> recordsForTopicS1 = actualRecords.recordsForTopic(topicName("s1.a"));
        assertThat(recordsForTopicS1.size()).isEqualTo(expectedCountPerSchema);
        IntStream.range(0, expectedCountPerSchema).forEach(i -> VerifyRecord.isValidInsert(recordsForTopicS1.remove(0), PK_FIELD, pks[i]));

        List<SourceRecord> recordsForTopicS2 = actualRecords.recordsForTopic(topicName("s2.a"));
        assertThat(recordsForTopicS2.size()).isEqualTo(expectedCountPerSchema);
        IntStream.range(0, expectedCountPerSchema).forEach(i -> VerifyRecord.isValidInsert(recordsForTopicS2.remove(0), PK_FIELD, pks[i]));
    }

    protected void assertSourceInfoMillisecondTransactionTimestamp(SourceRecord record, long ts_ms, long tolerance_ms) {
        assertTrue(record.value() instanceof Struct);
        Struct source = ((Struct) record.value()).getStruct("source");
        // 1 minute difference is okay
        System.out.println("TS_MS\t" + source.getInt64("ts_ms"));
        assertTrue(Math.abs(ts_ms - source.getInt64("ts_ms")) < tolerance_ms);
    }

    private <T> void validateConfigField(Config config, Field field, T expectedValue) {
        assertNoConfigurationErrors(config, field);
        Object actualValue = configValue(config, field.name()).value();
        if (actualValue == null) {
            actualValue = field.defaultValue();
        }
        if (expectedValue == null) {
            assertThat(actualValue).isNull();
        }
        else {
            if (expectedValue instanceof EnumeratedValue) {
                assertThat(((EnumeratedValue) expectedValue).getValue()).isEqualTo(actualValue.toString());
            }
            else {
                assertThat(expectedValue).isEqualTo(actualValue);
            }
        }
    }

    private void validateFieldDef(Field expected) {
        ConfigDef configDef = connector.config();
        assertThat(configDef.names()).contains(expected.name());
        ConfigDef.ConfigKey key = configDef.configKeys().get(expected.name());
        assertThat(key).isNotNull();
        assertThat(key.name).isEqualTo(expected.name());
        assertThat(key.displayName).isEqualTo(expected.displayName());
        assertThat(key.importance).isEqualTo(expected.importance());
        assertThat(key.documentation).isEqualTo(expected.description());
        assertThat(key.type).isEqualTo(expected.type());
        assertThat(key.defaultValue).isEqualTo(ConfigDef.parseType(expected.name(), expected.defaultValue(), expected.type()));
        assertThat(key.dependents).isEqualTo(expected.dependents());
        assertThat(key.width).isNotNull();
        assertThat(key.group).isNotNull();
        assertThat(key.orderInGroup).isGreaterThan(0);
        assertThat(key.validator).isNull();
        assertThat(key.recommender).isNull();
    }

    private void waitForSnapshotToBeCompleted() throws InterruptedException {
        waitForSnapshotToBeCompleted("postgres", TestHelper.TEST_SERVER);
    }

    private void waitForStreamingRunning() throws InterruptedException {
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
    }

    private void startAndAdvanceSlotPastOffset() throws Exception {
        TestHelper.execute(SETUP_TABLES_STMT);

        // Start connector, process initial snapshot, then stop
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.name())
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "s1.a")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build());
        assertConnectorIsRunning();

        consumeRecordsByTopic(1);

        final SlotState slotBeforeStop = getDefaultReplicationSlot();
        stopConnector();
        assertConnectorNotRunning();

        // Insert more data
        TestHelper.execute(INSERT_STMT);

        // Manually advance the replication slot ahead of the stored offset
        try (PostgresConnection connection = TestHelper.create()) {
            connection.execute(String.format(
                    "SELECT pg_replication_slot_advance('%s', pg_current_wal_lsn())",
                    ReplicationConnection.Builder.DEFAULT_SLOT_NAME));
        }

        assertThat(getDefaultReplicationSlot().slotLastFlushedLsn())
                .describedAs("Slot should be advanced past original position")
                .isGreaterThan(slotBeforeStop.slotLastFlushedLsn());
    }

    @Test
    @FixFor("DBZ-9427")
    public void shouldValidateGuardrailLimitsExceedsMaximumTables() throws Exception {
        // This captures all logged messages, allowing us to verify log message was written.
        final LogInterceptor logInterceptor = new LogInterceptor(CommonConnectorConfig.class);

        // Create multiple schemas and tables to test the guardrail limits
        TestHelper.dropAllSchemas();
        String createSchemas = "CREATE SCHEMA IF NOT EXISTS s1; CREATE SCHEMA IF NOT EXISTS s2;";
        TestHelper.execute(createSchemas);

        // Create multiple tables
        for (int i = 1; i <= 5; i++) {
            String createTable = String.format("CREATE TABLE s1.table%d (pk SERIAL, data VARCHAR(100), PRIMARY KEY(pk));", i);
            TestHelper.execute(createTable);
            TestHelper.execute(String.format("INSERT INTO s1.table%d (data) VALUES ('test');", i));
        }
        for (int i = 1; i <= 5; i++) {
            String createTable = String.format("CREATE TABLE s2.table%d (pk SERIAL, data VARCHAR(100), PRIMARY KEY(pk));", i);
            TestHelper.execute(createTable);
            TestHelper.execute(String.format("INSERT INTO s2.table%d (data) VALUES ('test');", i));
        }

        // Configure with guardrail limit of 5 tables (less than the 10 we created)
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.*,s2.*")
                .with(CommonConnectorConfig.GUARDRAIL_COLLECTIONS_MAX, 5)
                .build();

        // The connector should continue to run even after exceeding the guardrail limit
        logger.info("Attempting to start connector with guardrail limit exceeded, expect a warning");
        start(PostgresConnector.class, config, (success, msg, error) -> {
            assertThat(success).isTrue();
            assertThat(error).isNull();
        });
        assertConnectorIsRunning();
        waitForStreamingRunning();

        final var records = consumeRecordsByTopic(10);
        assertThat(records.allRecordsInOrder()).hasSize(10);
        assertThat(records.topics()).hasSize(10);
        assertThat(logInterceptor.containsWarnMessage("Guardrail limit exceeded")).isTrue();
    }

    @Test
    @FixFor("DBZ-9427")
    public void shouldValidateGuardrailLimitsExceedsMaximumTablesAndFailConnector() throws Exception {
        // Create multiple schemas and tables to test the guardrail limits
        TestHelper.dropAllSchemas();
        String createSchemas = "CREATE SCHEMA IF NOT EXISTS s1; CREATE SCHEMA IF NOT EXISTS s2;";
        TestHelper.execute(createSchemas);

        // Create multiple tables
        for (int i = 1; i <= 5; i++) {
            String createTable = String.format("CREATE TABLE s1.table%d (pk SERIAL, data VARCHAR(100), PRIMARY KEY(pk));", i);
            TestHelper.execute(createTable);
            TestHelper.execute(String.format("INSERT INTO s1.table%d (data) VALUES ('test');", i));
        }
        for (int i = 1; i <= 5; i++) {
            String createTable = String.format("CREATE TABLE s2.table%d (pk SERIAL, data VARCHAR(100), PRIMARY KEY(pk));", i);
            TestHelper.execute(createTable);
            TestHelper.execute(String.format("INSERT INTO s2.table%d (data) VALUES ('test');", i));
        }

        // Configure with guardrail limit of 5 tables (less than the 10 we created)
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.*,s2.*")
                .with(CommonConnectorConfig.GUARDRAIL_COLLECTIONS_MAX, 5)
                .with(CommonConnectorConfig.GUARDRAIL_COLLECTIONS_LIMIT_ACTION, "fail")
                .build();

        // The connector should fail to start due to exceeding the guardrail limit
        logger.info("Attempting to start connector with guardrail limit exceeded, expect an error");
        start(PostgresConnector.class, config, (success, msg, error) -> {
            assertThat(success).isFalse();
            assertThat(error).isNotNull();
            assertThat(error.getMessage()).contains("Guardrail limit exceeded");
        });
        assertConnectorNotRunning();
    }

    @Test
    @FixFor("DBZ-9427")
    public void shouldStartSuccessfullyWithinGuardrailLimits() throws Exception {
        // Create a few tables within the guardrail limit
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication();
        TestHelper.dropDefaultReplicationSlot();

        String createSchemas = "CREATE SCHEMA IF NOT EXISTS s1;";
        TestHelper.execute(createSchemas);

        // Create 3 tables (well below the limit of 10)
        for (int i = 1; i <= 3; i++) {
            String createTable = String.format("CREATE TABLE s1.table%d (pk SERIAL, data VARCHAR(100), PRIMARY KEY(pk));", i);
            TestHelper.execute(createTable);
            TestHelper.execute(String.format("INSERT INTO s1.table%d (data) VALUES ('test');", i));
        }

        // Configure with guardrail limit of 10 tables
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "s1.*")
                .with(CommonConnectorConfig.GUARDRAIL_COLLECTIONS_MAX, 10)
                .with(CommonConnectorConfig.GUARDRAIL_COLLECTIONS_LIMIT_ACTION, "fail")
                .build();

        // The connector should start successfully
        start(PostgresConnector.class, config);
        waitForSnapshotToBeCompleted();

        // Consume all records to ensure the connector is working
        SourceRecords records = consumeRecordsByTopic(3); // 3 tables
        assertThat(records).isNotNull();
        assertThat(records.topics()).hasSize(3);

        stopConnector();
    }

    @Test
    @DisplayName("Configuring multiple signal data collection for single task connector should fail the configuration validation")
    public void signalDataCollectionValidation() throws Exception {
        // Testing.Print.enable();

        Configuration config = Configuration.create()
                .with("connector.class", "io.debezium.connector.postgresql.PostgresConnector")
                .with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, String.join(",", "s1.signal_table1", "s1.signal_table2"))
                .build();

        PostgresConnector connector = new PostgresConnector();
        Config validatedConfig = connector.validate(config.asMap());

        assertConfigurationErrors(validatedConfig, PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, 1);
    }

    @Test
    @FixFor("DBZ-1258")
    public void shouldEmitPlaceholderForUnchangedJsonbColumnOnUpdate() throws Exception {
        TestHelper.execute(
                "DROP SCHEMA IF EXISTS dbz1258 CASCADE;",
                "CREATE SCHEMA dbz1258;",
                "CREATE TABLE dbz1258.toast_test (pk SERIAL PRIMARY KEY, label TEXT NOT NULL, payload JSONB);");

        final String topic = topicName("dbz1258.toast_test");

        // The placeholder Debezium emits when a TOAST column value cannot be obtained
        // from the WAL stream (configured via UNAVAILABLE_VALUE_PLACEHOLDER, default below).
        final String placeholder = "__debezium_unavailable_value";

        // Build a jsonb value large enough (>2KB) to be stored via TOAST by PostgreSQL.
        // Without a TOASTed value, pgoutput sends the column as type 't' (text present) on
        // every UPDATE — the fix code path is never reached. With a real TOAST value,
        // pgoutput sends type 'u' (unchanged toast) for an UPDATE that did not modify the column.
        final String largeValue = RandomStringUtils.randomAlphanumeric(10000);
        final String largeJsonb = "{\"data\": \"" + largeValue + "\"}";

        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "dbz1258.toast_test")
                // Keep REPLICA IDENTITY DEFAULT (no explicit setting) so that old tuples
                // only carry primary-key columns — this is the setting that triggers DBZ-1258.
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        waitForStreamingRunning();

        // ── Scenario 1: INSERT — jsonb must be the real inserted value ─────
        TestHelper.execute(
                "INSERT INTO dbz1258.toast_test (label, payload) VALUES ('initial', '" + largeJsonb.replace("'", "''") + "');");

        SourceRecords insertRecords = consumeRecordsByTopic(1);
        assertThat(insertRecords.recordsForTopic(topic)).hasSize(1);

        Struct insertAfter = ((Struct) insertRecords.recordsForTopic(topic).get(0).value()).getStruct("after");
        assertThat(insertAfter.get("payload")).isEqualTo(largeJsonb);

        // ── Scenario 2: UPDATE that does NOT touch the jsonb column ────────
        // Before fix → null. After fix → placeholder string.
        TestHelper.execute(
                "UPDATE dbz1258.toast_test SET label = 'updated' WHERE pk = 1;");

        SourceRecords updateRecords = consumeRecordsByTopic(1);
        assertThat(updateRecords.recordsForTopic(topic)).hasSize(1);

        Struct updateAfter = ((Struct) updateRecords.recordsForTopic(topic).get(0).value()).getStruct("after");
        assertThat(updateAfter.get("label")).isEqualTo("updated");

        // unchanged jsonb must not be null — real value from cache or placeholder, never null
        Object payloadAfterUpdate = updateAfter.get("payload");
        assertThat(payloadAfterUpdate).isNotNull();
        assertThat(payloadAfterUpdate).satisfiesAnyOf(
                v -> assertThat(v).isEqualTo(largeJsonb),
                v -> assertThat(v).isEqualTo(placeholder));

        // ── Scenario 3: INSERT with an explicit NULL jsonb — must stay null ─
        // A genuine NULL in the column must not be confused with a TOAST marker.
        TestHelper.execute(
                "INSERT INTO dbz1258.toast_test (label, payload) VALUES ('nulljson', NULL);");

        SourceRecords nullInsertRecords = consumeRecordsByTopic(1);
        Struct nullInsertAfter = ((Struct) nullInsertRecords.recordsForTopic(topic).get(0).value()).getStruct("after");
        assertThat(nullInsertAfter.get("payload")).isNull();

        // ── Scenario 4: UPDATE that DOES change the jsonb column ──────────
        // When Debezium can see the new value in the WAL it must pass it through unchanged.
        TestHelper.execute(
                "UPDATE dbz1258.toast_test SET payload = '{\"new\": \"data\"}' WHERE pk = 1;");

        SourceRecords changedRecords = consumeRecordsByTopic(1);
        Struct changedAfter = ((Struct) changedRecords.recordsForTopic(topic).get(0).value()).getStruct("after");
        assertThat(changedAfter.get("payload")).isEqualTo("{\"new\": \"data\"}");

        stopConnector();
        TestHelper.execute("DROP SCHEMA IF EXISTS dbz1258 CASCADE;");
    }

    @Test
    @FixFor("debezium/dbz#1800")
    void shouldInitializeTypeRegistryOnlyOnceOnConnectorStart() throws Exception {
        LogInterceptor interceptor = new LogInterceptor(TypeRegistry.class);
        interceptor.setLoggerLevel(TypeRegistry.class, Level.TRACE);

        // Verify that TypeRegistry is created only once even if multiple
        // snapshot connections are established.
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MAX_THREADS, 2)
                .build();

        start(PostgresConnector.class, config);
        waitForSnapshotToBeCompleted();
        assertConnectorIsRunning();

        List<String> matched = interceptor.getLogEntriesThatContainsMessage("Priming type registry with database types");
        assertThat(matched.size()).isEqualTo(1);

        stopConnector();
    }

    @Test
    @FixFor("debezium/dbz#1863")
    public void testTrustGreaterLsnWithNonCapturedTableUpdates() throws Exception {
        // This test verifies that when offset.mismatch.strategy is set to trust_greater_lsn,
        // updates to non-captured tables (i.e., tables not included in the publication) do
        // not cause connector restart failures.
        // In this test, s1.a is treated as the captured table, and s2.a as the non-captured table.

        final String PUBLICATION = "dbz_s1_a";
        final String SLOT = "dbz_s1_a_slot";

        try {
            TestHelper.execute(SETUP_TABLES_STMT);
            TestHelper.execute("CREATE PUBLICATION " + PUBLICATION + " FOR TABLE s1.a;");

            Configuration.Builder configBuilder = TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, "false")
                    .with(PostgresConnectorConfig.PROVIDE_TRANSACTION_METADATA, "true")
                    .with(PostgresConnectorConfig.PUBLICATION_NAME, PUBLICATION)
                    .with(PostgresConnectorConfig.PLUGIN_NAME, LogicalDecoder.PGOUTPUT)
                    .with(PostgresConnectorConfig.LSN_FLUSH_MODE, "connector_and_driver")
                    .with(PostgresConnectorConfig.SLOT_NAME, SLOT)
                    .with(PostgresConnectorConfig.OFFSET_SLOT_MISMATCH_STRATEGY, "trust_greater_lsn");

            start(PostgresConnector.class, configBuilder.build());
            assertConnectorIsRunning();

            try (PostgresConnection connection = TestHelper.create()) {
                Lsn lsnBeforeCapturedTableInsert = Lsn.valueOf(getConfirmedFlushLsn(connection, LogicalDecoder.PGOUTPUT, SLOT));
                TestHelper.execute("INSERT INTO s2.a (aa, bb) VALUES (2, 'hello');");

                Awaitility.await()
                        .alias("confirmed_flush_lsn did not advance after non-captured table update")
                        .pollInterval(1000, TimeUnit.MILLISECONDS)
                        .atMost(waitTimeForRecords() * 30, TimeUnit.SECONDS)
                        .until(() -> {
                            Lsn lsnAfterNonCapturedTableInsert = Lsn.valueOf(getConfirmedFlushLsn(connection, LogicalDecoder.PGOUTPUT, SLOT));
                            return lsnAfterNonCapturedTableInsert.compareTo(lsnBeforeCapturedTableInsert) > 0;
                        });
            }
            stopConnector();
            assertConnectorNotRunning();

            LogInterceptor interceptor = new LogInterceptor(PostgresReplicationConnection.class);

            start(PostgresConnector.class, configBuilder.build());

            // Note we do not call assertConnectorIsRunning() immediately after start().
            // When the issue occurs, the connector fails during the startup process.
            // Calling assertConnectorIsRunning() too early can incorrectly succeed
            // because the connector is still in the process of starting.
            Awaitility.await().atMost(waitTimeForRecords() * 5, TimeUnit.SECONDS)
                    .until(() -> interceptor
                            .containsMessage("Starting replication stream from LSN"));
            assertConnectorIsRunning();

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            TestHelper.execute("DROP PUBLICATION IF EXISTS " + PUBLICATION + ";");
            TestHelper.execute("SELECT pg_drop_replication_slot('" + SLOT + "');");
        }
    }

    @Test
    @FixFor("debezium/dbz#76")
    void shouldNotLoseDataOnRestartWithInterleavedTransactions() throws Exception {
        // Reproduces the silent data loss scenario reported on Zulip (debezium/dbz#76).
        //
        // Root cause: with provide.transaction.metadata=true and interleaved transactions,
        // after restart WalPositionLocator can falsely match the stored COMMIT LSN to a
        // DML event from the next transaction at the same WAL position (PG 17+ assigns
        // txn->end_lsn = byte after COMMIT, which can equal the next DML's change->lsn).
        //
        // The fix: WalPositionLocator detects this false LSN match (stored event was COMMIT
        // but received event is not COMMIT at the same position) and resumes from the first
        // LSN received, ensuring no events are silently filtered.

        TestHelper.execute(
                "DROP TABLE IF EXISTS t_long;",
                "DROP TABLE IF EXISTS t_short;",
                "CREATE TABLE t_long (id INT PRIMARY KEY);",
                "CREATE TABLE t_short (id INT PRIMARY KEY);");

        try {
            final Configuration config = TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                    .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "public.t_long,public.t_short")
                    .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                    .with(PostgresConnectorConfig.PROVIDE_TRANSACTION_METADATA, Boolean.TRUE)
                    .build();

            start(PostgresConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning();

            // Session A: start a long-running transaction AFTER connector is streaming,
            // so A's DML WAL positions are after the slot's starting LSN but BEFORE B's.
            PostgresConnection connA = TestHelper.create();
            connA.setAutoCommit(false);
            connA.executeWithoutCommitting("INSERT INTO t_long SELECT generate_series(1,5)");

            // Session B: auto-commit insert — Debezium processes this transaction fully,
            // including the COMMIT record (transaction metadata), which carries lsn_commit.
            // B's COMMIT LSN is ABOVE A's DML WAL positions because A inserted first.
            TestHelper.execute("INSERT INTO t_short VALUES (90)");

            // Consume B's transaction: BEGIN + DML + COMMIT = 3 records
            final SourceRecords batchB = consumeRecordsByTopic(3);
            assertThat(batchB.recordsForTopic(topicName("public.t_short"))).hasSize(1);

            // Session A: insert more rows while Debezium is running (still no commit).
            // These DMLs go into the WAL AFTER B's COMMIT position.
            connA.executeWithoutCommitting("INSERT INTO t_long SELECT generate_series(6,10)");

            // Stop connector — slot is preserved
            stopConnector();

            // Session A: commit the long-running transaction (while Debezium is stopped)
            connA.connection().commit();
            connA.close();

            // Restart the connector
            start(PostgresConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning();

            // All 10 rows from A's transaction must arrive after restart.
            // With provide.transaction.metadata=true: BEGIN + 10 DMLs + COMMIT = 12 records
            final SourceRecords afterRestart = consumeRecordsByTopic(12);
            final List<SourceRecord> longRecords = afterRestart.recordsForTopic(topicName("public.t_long"));
            assertThat(longRecords).as("All 10 rows from session A's transaction must be captured")
                    .hasSize(10);

            final Set<Integer> capturedIds = new HashSet<>();
            for (SourceRecord record : longRecords) {
                final Struct after = (Struct) ((Struct) record.value()).get(Envelope.FieldName.AFTER);
                capturedIds.add(after.getInt32("id"));
            }
            assertThat(capturedIds).as("All IDs from 1-10 must be present — no silent data loss")
                    .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        }
        finally {
            stopConnector();
            TestHelper.execute("DROP TABLE IF EXISTS t_long;", "DROP TABLE IF EXISTS t_short;");
        }
    }

    @Test
    @FixFor("debezium/dbz#2139")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 10, reason = "Database version less than 10.0")
    public void testShouldFailTaskWhenRoleCannotLogin() throws Exception {
        // Start from a clean slate and create the database objects + a dedicated user
        TestHelper.dropAllSchemas();
        // Drop unconditionally, other tests may leave the publication behind regardless of the decoder
        TestHelper.execute("DROP PUBLICATION IF EXISTS " + ReplicationConnection.Builder.DEFAULT_PUBLICATION_NAME + ";");
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.executeDDL("postgres_create_tables.ddl");

        TestHelper.execute(
                "DROP USER IF EXISTS canarytest;",
                "CREATE USER canarytest WITH REPLICATION LOGIN PASSWORD 'canarytest';",
                "GRANT ALL PRIVILEGES ON DATABASE postgres TO canarytest;",
                "GRANT ALL ON ALL TABLES IN SCHEMA public TO canarytest;",
                "GRANT USAGE ON SCHEMA public TO canarytest;");

        try {
            // Pre-create the publication as superuser so the non-superuser 'canarytest'
            // does not need to run CREATE PUBLICATION ... FOR ALL TABLES (which requires superuser).
            // Only pgoutput uses a publication.
            TestHelper.createPublicationForAllTables();

            Configuration config = TestHelper.defaultConfig()
                    .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                    .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                    .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, "disabled")
                    .with(PostgresConnectorConfig.DATABASE_CONFIG_PREFIX + JdbcConfiguration.USER, "canarytest")
                    .with(PostgresConnectorConfig.DATABASE_CONFIG_PREFIX + JdbcConfiguration.PASSWORD, "canarytest")
                    .build();

            // The engine's completion callback fires when the task terminates.
            // For a permanent auth failure the task must FAIL (error != null),
            // not retry indefinitely.
            final CountDownLatch latch = new CountDownLatch(1);
            final DebeziumEngine.CompletionCallback completionCallback = (success, message, error) -> {
                if (!success && error != null) {
                    latch.countDown();
                }
            };

            start(PostgresConnector.class, config, completionCallback);
            assertConnectorIsRunning();
            waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

            // Now permanently break the connection: revoke the role's ability to log in
            // and terminate its active backend so it is forced to reconnect.
            TestHelper.execute("ALTER USER canarytest NOLOGIN;");
            TestHelper.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity " +
                            "WHERE usename = 'canarytest' AND pid <> pg_backend_pid();");

            // The task should transition to FAILED (the engine completes with an error),
            // rather than looping forever in a retriable-restart state.
            if (!latch.await(TestHelper.waitTimeForRecords() * 15L, TimeUnit.SECONDS)) {
                fail("Connector task did not fail within the expected time after the role was denied login");
            }

            assertConnectorNotRunning();
        }
        finally {
            stopConnector();

            // re-enable login so the role can be cleaned up
            TestHelper.execute("ALTER USER canarytest LOGIN;");
            // revoke database-level grant (blocks DROP USER otherwise)
            TestHelper.execute("REVOKE ALL PRIVILEGES ON DATABASE postgres FROM canarytest;");
            // drop owned objects + remaining privileges
            TestHelper.execute("DROP OWNED BY canarytest CASCADE;");
            // now the role can be dropped
            TestHelper.execute("DROP USER IF EXISTS canarytest;");
            // clean up the pre-created publication
            TestHelper.dropPublication();
        }
    }

    /**
     * Captures the {@code JDBC_CONNECTION} bean so a test can check whether it has been connected.
     */
    public static class BeanConnectionCapturingPostProcessor implements PostProcessor, BeanRegistryAware {
        static volatile PostgresConnection connection;

        @Override
        public void injectBeanRegistry(BeanRegistry beanRegistry) {
            connection = beanRegistry.lookupByName(StandardBeanNames.JDBC_CONNECTION, PostgresConnection.class);
        }

        @Override
        public void configure(Map<String, ?> properties) {
        }

        @Override
        public void apply(Object key, Struct value) {
        }

        @Override
        public void close() {
        }
    }

    @Test
    @FixFor("debezium/dbz#2430")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 13, reason = "max_slot_wal_keep_size and wal_status need PostgreSQL 13")
    public void testShouldFailTaskWhenReplicationSlotIsInvalidated() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropPublication();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.execute(CREATE_TABLES_STMT);

        final Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.SLOT_NAME, ReplicationConnection.Builder.DEFAULT_SLOT_NAME)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .build();

        try {
            // First run: stream one change so an offset is stored, then stop and keep the slot
            start(PostgresConnector.class, config);
            assertConnectorIsRunning();
            waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
            TestHelper.execute("INSERT INTO s2.a (aa) VALUES (1);");
            consumeRecordsByTopic(1);
            stopConnector();

            // Push the inactive slot to wal_status = 'lost'
            try (PostgresConnection conn = TestHelper.create()) {
                conn.execute("ALTER SYSTEM SET max_slot_wal_keep_size = 0;", "SELECT pg_reload_conf();");
                Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(1)).until(() -> {
                    conn.execute("INSERT INTO s2.a (aa) VALUES (2);", "SELECT pg_switch_wal();", "CHECKPOINT;");
                    return conn.queryAndMap(
                            "SELECT wal_status FROM pg_replication_slots WHERE slot_name = '" + ReplicationConnection.Builder.DEFAULT_SLOT_NAME + "'",
                            rs -> rs.next() && "lost".equals(rs.getString(1)));
                });
                conn.execute("ALTER SYSTEM RESET max_slot_wal_keep_size;", "SELECT pg_reload_conf();");
            }

            // Second run: the task must FAIL, not restart itself in a RUNNING-looking loop
            final LogInterceptor interceptor = new LogInterceptor(ErrorHandler.class);
            final CountDownLatch latch = new CountDownLatch(1);
            final DebeziumEngine.CompletionCallback completionCallback = (success, message, error) -> {
                if (!success && error != null) {
                    latch.countDown();
                }
            };
            start(PostgresConnector.class, config, completionCallback);

            if (!latch.await(TestHelper.waitTimeForRecords() * 15L, TimeUnit.SECONDS)) {
                fail("Connector task did not fail after the replication slot was invalidated");
            }
            assertConnectorNotRunning();
            // ErrorHandler logs this only when it decides to restart on a retriable error
            assertThat(interceptor.containsMessage("retries will be attempted")).isFalse();
        }
        finally {
            stopConnector();
            try (PostgresConnection conn = TestHelper.create()) {
                conn.execute("ALTER SYSTEM RESET max_slot_wal_keep_size;", "SELECT pg_reload_conf();");
                conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE wal_status = 'lost' AND NOT active");
            }
            TestHelper.dropDefaultReplicationSlot();
        }
    }

}
