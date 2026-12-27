/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.DatabaseTcpProxy;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.txmetadata.TransactionStatus;
import io.debezium.schema.AbstractTopicNamingStrategy;
import io.debezium.util.Collect;
import io.debezium.util.Testing;

/**
 * @author Chris Cranford
 */
public abstract class BinlogTransactionMetadataIT<C extends SourceConnector> extends AbstractBinlogConnectorIT<C> {

    private static final String PRODUCT_INSERT_STMT = "INSERT INTO products (name, description, weight) VALUES ('robot', 'Toy robot', 1.304);";
    private static final String CUSTOMER_INSERT_STMT_1 = "INSERT INTO customers (first_name, last_name, email) VALUES ('Nitin', 'Agarwal', 'test1@abc.com' ); ";
    private static final String CUSTOMER_INSERT_STMT_2 = "INSERT INTO customers (first_name, last_name, email) VALUES ('Rajesh', 'Agarwal', 'test2@abc.com' ); ";
    private static final String ORDER_INSERT_STMT = "INSERT INTO orders (order_date, purchaser, quantity, product_id) VALUES ('2016-01-16', 1001, 1, 1); ";

    private static final Path SCHEMA_HISTORY_PATH = Testing.Files.createTestingPath("file-schema-history-tm.txt").toAbsolutePath();

    private static final String SERVER_NAME = "tm_test";
    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase(SERVER_NAME, "transaction_metadata_test").withDbHistoryPath(SCHEMA_HISTORY_PATH);

    private Configuration config;

    @BeforeEach
    void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Testing.Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Testing.Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    @Test
    void transactionMetadataEnabled() throws InterruptedException, SQLException {
        config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .build();

        start(getConnectorClass(), config);

        // Testing.Debug.enable();
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted(getConnectorName(), DATABASE.getServerName());
        try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName());) {
            try (JdbcConnection connection = db.connect()) {
                connection.setAutoCommit(false);
                connection.execute(CUSTOMER_INSERT_STMT_1, PRODUCT_INSERT_STMT, ORDER_INSERT_STMT, CUSTOMER_INSERT_STMT_2);
                connection.commit();
            }
        }
        String txId = null;
        List<SourceRecord> allRecords = new ArrayList<>();
        // read records until the transaction is found
        for (int i = 0; txId == null && i < 50; i++) {
            List<SourceRecord> records = consumeRecordsByTopic(100).allRecordsInOrder();
            txId = getTxId(records);
            allRecords.addAll(records);
        }
        assertNotNull("Failed to find the transaction", txId);
        int beginIndex = findFirstEvent(allRecords, txId);
        if (allRecords.size() < beginIndex + 6) {
            allRecords.addAll(consumeRecordsByTopic(6).allRecordsInOrder());
        }
        List<SourceRecord> transactionRecords = allRecords.subList(beginIndex, beginIndex + 1 + 4 + 1);
        assertFalse(transactionRecords.isEmpty());
        // BEGIN + 4 INSERT + END
        assertEquals(1 + 4 + 1, transactionRecords.size());
        String databaseName = DATABASE.getDatabaseName();
        String beginTxId = assertBeginTransaction(transactionRecords.get(0));
        assertEquals(txId, beginTxId);
        assertEndTransaction(transactionRecords.get(5), txId, 4, Collect.hashMapOf(databaseName + ".products", 1,
                databaseName + ".customers", 2,
                databaseName + ".orders", 1));
    }

    @Test
    @FixFor("DBZ-4077")
    public void shouldUseConfiguredTransactionTopicName() throws InterruptedException, SQLException {
        config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(AbstractTopicNamingStrategy.TOPIC_TRANSACTION, "tx.of.server")
                .build();

        start(getConnectorClass(), config);

        // Testing.Debug.enable();
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted(getConnectorName(), DATABASE.getServerName());
        try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName());) {
            try (JdbcConnection connection = db.connect()) {
                connection.setAutoCommit(false);
                connection.execute(CUSTOMER_INSERT_STMT_1, PRODUCT_INSERT_STMT, ORDER_INSERT_STMT, CUSTOMER_INSERT_STMT_2);
                connection.commit();
            }
        }

        // TX BEGIN + 4 changes + TX END
        SourceRecords records = consumeRecordsByTopic(1 + 4 + 1);
        List<SourceRecord> txnEvents = records.recordsForTopic(DATABASE.getServerName() + ".tx.of.server");
        assertThat(txnEvents).hasSize(2);
    }

    @Test
    @FixFor("DBZ-4077")
    public void shouldUseConfiguredTransactionTopicNameWithoutServerName() throws InterruptedException, SQLException {
        config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(AbstractTopicNamingStrategy.TOPIC_TRANSACTION, "mytransactions")
                .build();

        start(getConnectorClass(), config);

        // Testing.Debug.enable();
        assertConnectorIsRunning();

        waitForSnapshotToBeCompleted(getConnectorName(), DATABASE.getServerName());
        try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName());) {
            try (JdbcConnection connection = db.connect()) {
                connection.setAutoCommit(false);
                connection.execute(CUSTOMER_INSERT_STMT_1, PRODUCT_INSERT_STMT, ORDER_INSERT_STMT, CUSTOMER_INSERT_STMT_2);
                connection.commit();
            }
        }

        // TX BEGIN + 4 changes + TX END
        SourceRecords records = consumeRecordsByTopic(1 + 4 + 1);
        List<SourceRecord> txnEvents = records.recordsForTopic(DATABASE.getServerName() + ".mytransactions");
        assertThat(txnEvents).hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#633")
    public void shouldContinueTransactionEventCountersAfterRestartInMiddleOfTransaction() throws Exception {
        config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                // Keep the engine batches small so that stopping the connector cannot deliver records
                // past the middle of the transaction before the stop takes effect
                .with(CommonConnectorConfig.MAX_BATCH_SIZE, 32)
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

        // Write a single transaction interleaving two tables that is much larger than the record queue
        // of the test framework, so the connector is stopped before the whole transaction is delivered
        final int insertsPerTable = 150;
        try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            try (JdbcConnection connection = db.connect()) {
                final String[] inserts = new String[2 * insertsPerTable];
                for (int i = 0; i < insertsPerTable; i++) {
                    inserts[2 * i] = "INSERT INTO customers (first_name, last_name, email) VALUES ('first" + i + "', 'last" + i + "', 'customer" + i + "@test.com');";
                    inserts[2 * i + 1] = "INSERT INTO products (name, description, weight) VALUES ('product" + i + "', 'description " + i + "', 1.5);";
                }
                connection.setAutoCommit(false);
                connection.execute(inserts);
                connection.commit();
            }
        }

        // Consume the beginning of the transaction, then stop the connector while the rest of the
        // transaction is still being delivered
        final List<SourceRecord> records = new ArrayList<>(consumeRecordsByTopic(51).allRecordsInOrder());
        final String txId = findTransactionId(records);
        assertNotNull(txId, "Failed to find the transaction id");
        stopConnector();

        final Map<String, Object> committedOffset = readLastCommittedOffset(config, records.get(0).sourcePartition());
        assertThat(committedOffset)
                .as("Connector has to stop in the middle of the transaction")
                .containsKey(BinlogOffsetContext.EVENTS_TO_SKIP_OFFSET_KEY);

        start(getConnectorClass(), config);
        assertConnectorIsRunning();

        // Consume the rest of the transaction including its END event
        for (int i = 0; findTransactionStatusRecords(records, txId, TransactionStatus.END).isEmpty() && i < 15; i++) {
            records.addAll(consumeRecordsByTopic(100).allRecordsInOrder());
        }

        // Only a single BEGIN must be emitted for the transaction, the transaction start replayed
        // after the restart must not be propagated
        final List<SourceRecord> beginRecords = findTransactionStatusRecords(records, txId, TransactionStatus.BEGIN);
        assertEquals(1, beginRecords.size(), "Duplicate BEGIN event emitted after restart");
        assertBeginTransaction(beginRecords.get(0));

        // Event counters must continue after the restart instead of being reset
        assertDataCollectionOrderContinues(records, DATABASE.topicForTable("customers"), txId, insertsPerTable);
        assertDataCollectionOrderContinues(records, DATABASE.topicForTable("products"), txId, insertsPerTable);

        final List<SourceRecord> endRecords = findTransactionStatusRecords(records, txId, TransactionStatus.END);
        assertFalse(endRecords.isEmpty(), "Failed to find the transaction END event");
        final String databaseName = DATABASE.getDatabaseName();
        assertEndTransaction(endRecords.get(0), txId, 2 * insertsPerTable, Collect.hashMapOf(
                databaseName + ".customers", insertsPerTable,
                databaseName + ".products", insertsPerTable));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 100 })
    @FixFor("debezium/dbz#3377")
    public void shouldKeepTheOrderNumbersWhenTheClientReconnectsInsideTransaction(int bufferSize) throws Exception {
        assumeTrue(DATABASE.defaultConfig().build().getString("database.ssl.mode").startsWith("disable"), "The proxy looks for a text in the traffic");

        try (DatabaseTcpProxy proxy = DatabaseTcpProxy.forward(
                System.getProperty("database.hostname", "localhost"),
                Integer.parseInt(System.getProperty("database.port", "3306")))) {
            config = DATABASE.defaultConfig()
                    .with(BinlogConnectorConfig.HOSTNAME, proxy.getHostname())
                    .with(BinlogConnectorConfig.PORT, proxy.getPort())
                    .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                    .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                    .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                    .with(BinlogConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, bufferSize)
                    // The heartbeat period is shorter than this. MySQL 5.7 sends a heartbeat for each event that it skips if the period is below one second,
                    // and these would fill the buffer.
                    .with(BinlogConnectorConfig.KEEP_ALIVE_INTERVAL_MS, 2_000)
                    .build();

            start(getConnectorClass(), config);
            assertConnectorIsRunning();
            waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

            // The connection goes silent in the third row. So the client connects again, and the server sends the transaction again.
            proxy.goSilentAfter("robot 3");
            try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName());
                    JdbcConnection connection = db.connect()) {
                connection.setAutoCommit(false);
                connection.execute(IntStream.rangeClosed(1, 4)
                        .mapToObj(i -> "INSERT INTO products (name, description, weight) VALUES ('robot " + i + "', 'Toy robot', 1.304);")
                        .toArray(String[]::new));
            }

            final String transactionTopic = DATABASE.getServerName() + ".transaction";
            final List<SourceRecord> records = consumeRecordsByTopicUntil((count, record) -> transactionTopic.equals(record.topic())
                    && TransactionStatus.END.name().equals(((Struct) record.value()).getString("status")), Duration.ofSeconds(60)).allRecordsInOrder();

            // The first two rows come twice, with the same numbers. They can come once more if the server is slow, because the client then connects again.
            assertThat(records.stream()
                    .filter(record -> !transactionTopic.equals(record.topic()))
                    .map(record -> (Struct) record.value())
                    .map(value -> value.getStruct("after").getString("name") + "=" + value.getStruct("transaction").getInt64("total_order")))
                    .containsOnly("robot 1=1", "robot 2=2", "robot 3=3", "robot 4=4")
                    .filteredOn("robot 1=1"::equals).hasSizeGreaterThanOrEqualTo(2);
            assertEndTransaction(records.get(records.size() - 1), assertBeginTransaction(records.get(0)), 4,
                    Collect.hashMapOf(DATABASE.getDatabaseName() + ".products", 4));
            stopConnector();
        }
    }

    @Test
    @FixFor("debezium/dbz#2738")
    public void shouldEmitTransactionMetadataForXaTransaction() throws InterruptedException {
        config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(BinlogConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, 0)
                .build();

        start(getConnectorClass(), config);
        assertConnectorIsRunning();
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

        executeStatements(DATABASE.getDatabaseName(),
                "XA START 'xa1'", CUSTOMER_INSERT_STMT_1, PRODUCT_INSERT_STMT, "XA END 'xa1'", "XA PREPARE 'xa1'", "XA COMMIT 'xa1'");

        final List<SourceRecord> records = consumeRecordsByTopic(4).allRecordsInOrder();
        assertThat(records).hasSize(4);
        final String txId = assertBeginTransaction(records.get(0));
        final String databaseName = DATABASE.getDatabaseName();
        assertEndTransaction(records.get(3), txId, 2, Collect.hashMapOf(databaseName + ".customers", 1, databaseName + ".products", 1));
    }

    private String findTransactionId(List<SourceRecord> records) {
        return records.stream()
                .filter(record -> record.topic().equals(DATABASE.topicForTable("customers"))
                        || record.topic().equals(DATABASE.topicForTable("products")))
                .map(record -> ((Struct) record.value()).getStruct("transaction").getString("id"))
                .findFirst()
                .orElse(null);
    }

    private List<SourceRecord> findTransactionStatusRecords(List<SourceRecord> records, String txId, TransactionStatus status) {
        final String transactionTopic = DATABASE.getServerName() + ".transaction";
        final List<SourceRecord> statusRecords = new ArrayList<>();
        for (SourceRecord record : records) {
            if (transactionTopic.equals(record.topic())) {
                final Struct value = (Struct) record.value();
                if (status.name().equals(value.getString("status")) && txId.equals(value.getString("id"))) {
                    statusRecords.add(record);
                }
            }
        }
        return statusRecords;
    }

    private void assertDataCollectionOrderContinues(List<SourceRecord> records, String topic, String txId, int expectedLastOrder) {
        long previousOrder = 0;
        long lastOrder = 0;
        for (SourceRecord record : records) {
            if (!topic.equals(record.topic())) {
                continue;
            }
            final Struct transaction = ((Struct) record.value()).getStruct("transaction");
            assertEquals(txId, transaction.getString("id"));
            final long order = transaction.getInt64("data_collection_order");
            assertThat(order)
                    .as("data_collection_order was reset within transaction %s on topic %s", txId, topic)
                    .isGreaterThanOrEqualTo(previousOrder);
            previousOrder = order;
            lastOrder = order;
        }
        assertEquals(expectedLastOrder, lastOrder, "Unexpected last data_collection_order for " + topic);
    }

    private String getTxId(List<SourceRecord> records) {
        Optional<Struct> product = records.stream()
                .map(sr -> (Struct) sr.value())
                .filter(sr -> sr.schema().field("source") != null)
                .filter(sr -> sr.getStruct("source").getString("table").equals("products"))
                .filter(s -> s.getStruct("after").getString("description").equals("Toy robot"))
                .findFirst();
        return product.map(struct -> (String) struct.getStruct("transaction").get("id")).orElse(null);
    }

    private int findFirstEvent(List<SourceRecord> records, String txId) {
        int i = 0;
        for (SourceRecord sr : records) {
            if (((Struct) sr.value()).getString("id").equals(txId)) {
                return i;
            }
            i++;
        }
        return -1;
    }

}
