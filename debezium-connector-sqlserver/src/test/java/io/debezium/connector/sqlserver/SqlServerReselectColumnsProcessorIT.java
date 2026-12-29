/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.util.TestHelper;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.processors.AbstractReselectProcessorTest;
import io.debezium.processors.reselect.ReselectColumnsPostProcessor;
import io.debezium.util.Testing;

/**
 * SQL Server integration tests for {@link ReselectColumnsPostProcessor}.
 *
 * @author Chris Cranford
 */
public class SqlServerReselectColumnsProcessorIT extends AbstractReselectProcessorTest<SqlServerConnector> {

    private SqlServerConnection connection;

    @BeforeEach
    public void beforeEach() throws Exception {
        TestHelper.createTestDatabase();
        connection = TestHelper.testConnection();
        connection.setAutoCommit(false);

        initializeConnectorTestFramework();
        Testing.Files.delete(TestHelper.SCHEMA_HISTORY_PATH);

        super.beforeEach();
    }

    @AfterEach
    public void afterEach() throws Exception {
        super.afterEach();
        if (connection != null) {
            connection.close();
        }
    }

    @Override
    protected Class<SqlServerConnector> getConnectorClass() {
        return SqlServerConnector.class;
    }

    @Override
    protected JdbcConnection databaseConnection() {
        return connection;
    }

    @Override
    protected Configuration.Builder getConfigurationBuilder() {
        return TestHelper.defaultConfig()
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo\\.dbz4321")
                .with(SqlServerConnectorConfig.CUSTOM_POST_PROCESSORS, "reselector")
                .with("post.processors.reselector.type", ReselectColumnsPostProcessor.class.getName());
    }

    @Override
    protected String topicName() {
        return "server1.testDB1.dbo.dbz4321";
    }

    @Override
    protected String tableName() {
        return "dbo.dbz4321";
    }

    @Override
    protected String reselectColumnsList() {
        return tableName() + ":data";
    }

    @Override
    protected void createTable() throws Exception {
        connection.execute("CREATE TABLE dbz4321 (id int identity(1,1) primary key, data varchar(50), data2 int)");
    }

    @Override
    protected void dropTable() throws Exception {
    }

    @Override
    protected String getInsertWithValue() {
        return "INSERT INTO dbo.dbz4321 (data,data2) values ('one',1)";
    }

    @Override
    protected String getInsertWithNullValue() {
        return "INSERT INTO dbo.dbz4321 (data,data2) values (null,1)";
    }

    @Override
    protected void waitForStreamingStarted() throws InterruptedException {
        TestHelper.waitForStreamingStarted();
    }

    @Override
    protected SourceRecords consumeRecordsByTopicReselectWhenNullSnapshot() throws InterruptedException {
        // The second one is because the change gets captured by the table CDC
        // since the table's CDC was enabled before the snapshot.
        return consumeRecordsByTopic(3);
    }

    @Override
    protected void enableTableForCdc() throws Exception {
        TestHelper.enableTableCdc(connection, "dbz4321");
    }

    @Test
    @FixFor("debezium/dbz#3342")
    public void testColumnsReselectedWhenPrimaryKeyIsVarbinaryType() throws Exception {
        connection.execute("CREATE TABLE dbz_binary_key (id varbinary(16) primary key, data varchar(50), data2 int)");
        TestHelper.enableTableCdc(connection, "dbz_binary_key");

        Configuration config = getConfigurationBuilder()
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo\\.dbz_binary_key")
                .with("post.processors.reselector.reselect.columns.include.list", "dbo.dbz_binary_key:data")
                .build();

        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingStarted();

        // The insert has a null value that is re-selected, using the binary key, from the row's current state
        connection.executeWithoutCommitting("INSERT INTO dbo.dbz_binary_key (id,data,data2) values (0x0102FF,null,1)");
        connection.executeWithoutCommitting("UPDATE dbo.dbz_binary_key SET data = 'two' where id = 0x0102FF");
        connection.commit();

        final SourceRecords sourceRecords = consumeRecordsByTopic(2);
        final List<SourceRecord> tableRecords = sourceRecords.recordsForTopic("server1.testDB1.dbo.dbz_binary_key");

        final ByteBuffer expectedId = ByteBuffer.wrap(new byte[]{ 1, 2, (byte) 0xff });

        // Check insert
        SourceRecord record = tableRecords.get(0);
        Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("id")).isEqualTo(expectedId);
        assertThat(after.get("data")).isEqualTo("two");
        assertThat(after.get("data2")).isEqualTo(1);

        // Check update
        record = tableRecords.get(1);
        after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("id")).isEqualTo(expectedId);
        assertThat(after.get("data")).isEqualTo("two");
        assertThat(after.get("data2")).isEqualTo(1);
    }

    @Test
    @FixFor("debezium/dbz#3342")
    public void testColumnsReselectedWhenPrimaryKeyIsVarbinaryTypeWithHexHandlingMode() throws Exception {
        connection.execute("CREATE TABLE dbz_binary_key_hex (id varbinary(16) primary key, data varchar(50), data2 int)");
        TestHelper.enableTableCdc(connection, "dbz_binary_key_hex");

        Configuration config = getConfigurationBuilder()
                .with(SqlServerConnectorConfig.TABLE_INCLUDE_LIST, "dbo\\.dbz_binary_key_hex")
                .with(CommonConnectorConfig.BINARY_HANDLING_MODE, CommonConnectorConfig.BinaryHandlingMode.HEX)
                .with("post.processors.reselector.reselect.columns.include.list", "dbo.dbz_binary_key_hex:data")
                .build();

        start(SqlServerConnector.class, config);
        assertConnectorIsRunning();

        waitForStreamingStarted();

        // The insert has a null value that is re-selected, using the hex-decoded binary key, from the row's current state
        connection.executeWithoutCommitting("INSERT INTO dbo.dbz_binary_key_hex (id,data,data2) values (0x0102FF,null,1)");
        connection.executeWithoutCommitting("UPDATE dbo.dbz_binary_key_hex SET data = 'two' where id = 0x0102FF");
        connection.commit();

        final SourceRecords sourceRecords = consumeRecordsByTopic(2);
        final List<SourceRecord> tableRecords = sourceRecords.recordsForTopic("server1.testDB1.dbo.dbz_binary_key_hex");

        // Check insert
        SourceRecord record = tableRecords.get(0);
        Struct after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("id")).isEqualTo("0102ff");
        assertThat(after.get("data")).isEqualTo("two");
        assertThat(after.get("data2")).isEqualTo(1);

        // Check update
        record = tableRecords.get(1);
        after = ((Struct) record.value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(after.get("id")).isEqualTo("0102ff");
        assertThat(after.get("data")).isEqualTo("two");
        assertThat(after.get("data2")).isEqualTo(1);
    }
}
