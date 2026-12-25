/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.processors.AbstractReselectProcessorTest;
import io.debezium.processors.reselect.ReselectColumnsPostProcessor;

/**
 * Binlog-based connector integration tests for {@link ReselectColumnsPostProcessor}.
 *
 * @author Chris Cranford
 */
public abstract class BinlogReselectColumnsProcessorIT<C extends SourceConnector>
        extends AbstractReselectProcessorTest<C>
        implements BinlogConnectorTest<C> {

    private static final Path SCHEMA_HISTORY_PATH = Files
            .createTestingPath("file-schema-history-reselect-processor.txt").toAbsolutePath();

    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("processor", "empty")
            .withDbHistoryPath(SCHEMA_HISTORY_PATH);

    private BinlogTestConnection connection;

    @BeforeEach
    public void beforeEach() throws Exception {
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Files.delete(SCHEMA_HISTORY_PATH);
        connection = getTestDatabaseConnection(DATABASE.getDatabaseName());
        super.beforeEach();
    }

    @AfterEach
    public void afterEach() throws Exception {
        super.afterEach();
        if (connection != null) {
            connection.close();
        }
        Files.delete(SCHEMA_HISTORY_PATH);
    }

    @Override
    protected JdbcConnection databaseConnection() {
        return connection;
    }

    @Override
    protected Configuration.Builder getConfigurationBuilder() {
        return DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("dbz4321"))
                .with(BinlogConnectorConfig.CUSTOM_POST_PROCESSORS, "reselector")
                .with("post.processors.reselector.type", ReselectColumnsPostProcessor.class.getName());
    }

    @Override
    protected String topicName() {
        return DATABASE.topicForTable("dbz4321");
    }

    @Override
    protected String tableName() {
        return DATABASE.qualifiedTableName("dbz4321");
    }

    @Override
    protected String reselectColumnsList() {
        return DATABASE.qualifiedTableName("dbz4321") + ":data";
    }

    @Override
    protected void createTable() throws Exception {
        connection.execute("CREATE TABLE dbz4321 (id int primary key, data varchar(50), data2 int);");
    }

    @Override
    protected void dropTable() throws Exception {
    }

    @Override
    protected String getInsertWithValue() {
        return "INSERT INTO dbz4321 (id,data,data2) values (1,'one',1);";
    }

    @Override
    protected String getInsertWithNullValue() {
        return "INSERT INTO dbz4321 (id,data,data2) values (1,null,1);";
    }

    @Override
    protected void waitForStreamingStarted() throws InterruptedException {
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());
    }

    protected SourceRecords consumeRecordsByTopicReselectWhenNotNullSnapshot() throws InterruptedException {
        return consumeRecordsByTopic(7);
    }

    @Override
    protected SourceRecords consumeRecordsByTopicReselectWhenNotNullStreaming() throws InterruptedException {
        return consumeRecordsByTopic(10);
    }

    protected SourceRecords consumeRecordsByTopicReselectWhenNullSnapshot() throws InterruptedException {
        return consumeRecordsByTopic(7);
    }

    @Override
    protected SourceRecords consumeRecordsByTopicReselectWhenNullStreaming() throws InterruptedException {
        return consumeRecordsByTopic(8);
    }

    @Test
    @FixFor("debezium/dbz#3342")
    public void testColumnsReselectedWhenPrimaryKeyIsVarbinaryType() throws Exception {
        connection.execute("CREATE TABLE dbz_binary_key (id varbinary(16) primary key, data varchar(50), data2 int)");

        Configuration config = getConfigurationBuilder()
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("dbz_binary_key"))
                .with("post.processors.reselector.reselect.columns.include.list", DATABASE.qualifiedTableName("dbz_binary_key") + ":data")
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();

        waitForStreamingStarted();

        // The insert has a null value that is re-selected, using the binary key, from the row's current state
        connection.setAutoCommit(false);
        connection.executeWithoutCommitting("INSERT INTO dbz_binary_key (id,data,data2) values (0x0102FF,null,1)");
        connection.executeWithoutCommitting("UPDATE dbz_binary_key SET data = 'two' where id = 0x0102FF");
        connection.commit();

        final String dataTopic = DATABASE.topicForTable("dbz_binary_key");
        final AtomicInteger dataRecordCount = new AtomicInteger();
        final SourceRecords records = consumeRecordsByTopicUntil((recordsConsumed, record) -> dataTopic.equals(record.topic())
                && dataRecordCount.incrementAndGet() == 2);
        final List<SourceRecord> tableRecords = records.recordsForTopic(dataTopic);
        assertThat(tableRecords).hasSize(2);
        for (SourceRecord record : tableRecords) {
            final Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.getBytes("id")).containsExactly(1, 2, 0xff);
            assertThat(after.get("data")).isEqualTo("two");
            assertThat(after.get("data2")).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3342")
    public void testColumnsReselectedWhenPrimaryKeyIsBlobTypeWithBase64HandlingMode() throws Exception {
        // A BLOB column can be a key with a prefix index; with base64 its key is a string in the event
        connection.execute("CREATE TABLE dbz_blob_key (id blob, data varchar(50), data2 int, primary key (id(16)))");

        Configuration config = getConfigurationBuilder()
                .with(BinlogConnectorConfig.TABLE_INCLUDE_LIST, DATABASE.qualifiedTableName("dbz_blob_key"))
                .with(CommonConnectorConfig.BINARY_HANDLING_MODE, CommonConnectorConfig.BinaryHandlingMode.BASE64)
                .with("post.processors.reselector.reselect.columns.include.list", DATABASE.qualifiedTableName("dbz_blob_key") + ":data")
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();

        waitForStreamingStarted();

        connection.setAutoCommit(false);
        connection.executeWithoutCommitting("INSERT INTO dbz_blob_key (id,data,data2) values (0x0102FF,null,1)");
        connection.executeWithoutCommitting("UPDATE dbz_blob_key SET data = 'two' where id = 0x0102FF");
        connection.commit();

        final String expectedId = Base64.getEncoder().encodeToString(new byte[]{ 1, 2, (byte) 0xff });
        final String dataTopic = DATABASE.topicForTable("dbz_blob_key");
        final AtomicInteger dataRecordCount = new AtomicInteger();
        final SourceRecords records = consumeRecordsByTopicUntil((recordsConsumed, record) -> dataTopic.equals(record.topic())
                && dataRecordCount.incrementAndGet() == 2);
        final List<SourceRecord> tableRecords = records.recordsForTopic(dataTopic);
        assertThat(tableRecords).hasSize(2);
        for (SourceRecord record : tableRecords) {
            final Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
            assertThat(after.get("id")).isEqualTo(expectedId);
            assertThat(after.get("data")).isEqualTo("two");
            assertThat(after.get("data2")).isEqualTo(1);
        }
    }
}
