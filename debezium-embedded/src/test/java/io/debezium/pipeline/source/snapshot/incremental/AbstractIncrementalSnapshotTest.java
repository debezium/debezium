/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.stream.Collectors;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.junit.EqualityCheck;
import io.debezium.junit.SkipWhenConnectorUnderTest;
import io.debezium.junit.SkipWhenConnectorUnderTest.Connector;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.notification.IncrementalSnapshotNotificationService;
import io.debezium.pipeline.notification.channels.LogNotificationChannel;
import io.debezium.pipeline.notification.channels.SinkNotificationChannel;
import io.debezium.pipeline.signal.actions.snapshotting.StopSnapshot;
import io.debezium.util.Testing;
import io.strimzi.test.container.StrimziKafkaCluster;

public abstract class AbstractIncrementalSnapshotTest<T extends SourceConnector> extends AbstractSnapshotTest<T> {

    public static final String SNAPSHOT_FIELD_NAME = "snapshot";
    public static final String INCREMENTAL = "INCREMENTAL";
    protected static StrimziKafkaCluster kafkaCluster;

    protected String getSignalTypeFieldName() {
        return "type";
    }

    protected abstract String noPKTopicName();

    protected abstract String noPKTableName();

    protected String noPKTableDataCollectionId() {
        return noPKTableName();
    }

    protected String returnedIdentifierName(String queriedID) {
        return queriedID;
    }

    protected Optional<String> physicalRowIdentifierSurrogateKey() {
        return Optional.empty();
    }

    protected void sendAdHocSnapshotStopSignal(String... dataCollectionIds) throws SQLException {
        String collections = "";
        if (dataCollectionIds.length > 0) {
            final String dataCollectionIdsList = Arrays.stream(dataCollectionIds)
                    .map(x -> '"' + x + '"')
                    .collect(Collectors.joining(", "));
            collections = ",\"data-collections\": [" + dataCollectionIdsList + "]";
        }

        try (JdbcConnection connection = databaseConnection()) {
            String query = String.format(
                    "INSERT INTO %s VALUES('ad-hoc', 'stop-snapshot', '{\"type\": \"INCREMENTAL\"" + collections + "}')",
                    signalTableName());
            logger.info("Sending signal with query {}", query);
            connection.execute(query);
        }
    }

    protected void sendAdHocSnapshotSignal() throws SQLException {
        sendAdHocSnapshotSignal(tableDataCollectionId());
    }

    protected void sendAdHocKafkaSnapshotSignal() throws ExecutionException, InterruptedException {
        sendExecuteSnapshotKafkaSignal(tableDataCollectionId());
    }

    protected void sendExecuteSnapshotKafkaSignal(String fullTableNames) throws ExecutionException, InterruptedException {
        String signalValue = String.format(
                "{\"type\":\"execute-snapshot\",\"data\": {\"data-collections\": [\"%s\"], \"type\": \"INCREMENTAL\"}}",
                fullTableNames);
        sendKafkaSignal(signalValue);
    }

    protected String getSignalsTopic() {
        return "signals_topic";
    }

    protected void sendKafkaSignal(String signalValue) throws ExecutionException, InterruptedException {
        sendKafkaSignals(signalValue);
    }

    /**
     * Sends the given signals to the Kafka signal topic in order and with a single producer. Signals for
     * a connector share one partition, so the consumer processes them in the order given.
     */
    protected void sendKafkaSignals(String... signalValues) throws ExecutionException, InterruptedException {
        final Configuration signalProducerConfig = Configuration.create()
                .withDefault(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaCluster.getBootstrapServers())
                .withDefault(ProducerConfig.CLIENT_ID_CONFIG, "signals")
                .withDefault(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .withDefault(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .build();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(signalProducerConfig.asProperties())) {
            for (String signalValue : signalValues) {
                producer.send(new ProducerRecord<>(getSignalsTopic(), PARTITION_NO, SERVER_NAME, signalValue)).get();
            }
        }
    }

    /**
     * Sends the execute-snapshot signal immediately followed by the pause signal. Connectors whose
     * signal channel makes a single send expensive should override this to deliver both without the
     * latency of bringing up a second producer, which can let the snapshot finish before the pause is
     * processed.
     */
    protected void sendSnapshotAndPauseSignals() throws Exception {
        sendAdHocSnapshotSignal();
        sendPauseSignal();
    }

    protected void sendPauseSignal() throws SQLException {
        try (JdbcConnection connection = databaseConnection()) {
            String query = String.format("INSERT INTO %s VALUES('test-pause', 'pause-snapshot', '')", signalTableName());
            logger.info("Sending pause signal with query {}", query);
            connection.execute(query);
        }
    }

    protected void sendResumeSignal() throws SQLException {
        try (JdbcConnection connection = databaseConnection()) {
            String query = String.format("INSERT INTO %s VALUES('test-resume', 'resume-snapshot', '')", signalTableName());
            logger.info("Sending resume signal with query {}", query);
            connection.execute(query);
        }
    }

    @Test
    public void snapshotOnly() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, sourceRecord -> {
            assertThat(sourceRecord.stream().map(getSnapshotField()).collect(Collectors.toSet())).containsOnly(INCREMENTAL);
        });

        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    private static Function<SourceRecord, String> getSnapshotField() {
        return s -> s.sourceOffset().get(SNAPSHOT_FIELD_NAME).toString();
    }

    @Test
    public void invalidTablesInTheList() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal("invalid1", tableDataCollectionId(), "invalid2");

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void chunkReadErrorSkipsTableByDefault() throws Exception {
        // Testing.Print.enable();

        final LogInterceptor logInterceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);
        populateTable();
        startConnector();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), "no_such_column = 1"), "", tableDataCollectionId());

        Awaitility.await().atMost(getWaitDurationInSeconds())
                .until(() -> logInterceptor.containsMessage("Failed to read maximum key for table"));

        // streaming must continue after the failing table was skipped
        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < 10; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(), connection.quoteIdentifier(pkFieldName()), i + ROW_COUNT + 1, i + ROW_COUNT));
            }
            connection.commit();
        }

        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(10);
        for (int i = 0; i < 10; i++) {
            assertThat(dbChanges).contains(entry(i + ROW_COUNT + 1, i + ROW_COUNT));
        }
        assertConnectorIsRunning();
    }

    @Test
    public void chunkReadErrorFailsConnectorWhenFailOnErrorEnabled() throws Exception {
        // Testing.Print.enable();

        populateTable();
        final LogInterceptor notificationLogInterceptor = new LogInterceptor(LogNotificationChannel.class);
        final CountDownLatch engineStoppedWithError = new CountDownLatch(1);
        // retries are disabled so that the (retriable) read error fails the engine immediately
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_FAIL_ON_ERROR, true)
                .with(CommonConnectorConfig.MAX_RETRIES_ON_ERROR, 0)
                .with(CommonConnectorConfig.NOTIFICATION_ENABLED_CHANNELS, "log"),
                (success, message, error) -> {
                    if (error != null) {
                        engineStoppedWithError.countDown();
                    }
                },
                true);

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), "no_such_column = 1"), "", tableDataCollectionId());

        awaitEngineFailure(engineStoppedWithError, "Connector should fail when an incremental snapshot chunk cannot be read");
        assertConnectorNotRunning();
        assertThat(notificationLogInterceptor.containsMessage("SQL_EXCEPTION"))
                .describedAs("A failure notification should be emitted before the connector fails")
                .isTrue();
    }

    @Test
    public void unknownTableFailsConnectorWhenFailOnErrorEnabled() throws Exception {
        final CountDownLatch engineStoppedWithError = new CountDownLatch(1);
        // retries are disabled so that the failure fails the engine immediately
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_FAIL_ON_ERROR, true)
                .with(CommonConnectorConfig.MAX_RETRIES_ON_ERROR, 0),
                (success, message, error) -> {
                    if (error != null) {
                        engineStoppedWithError.countDown();
                    }
                },
                true);

        // the signalled table does not exist, so its schema cannot be resolved
        sendAdHocSnapshotSignal("invalid1");

        assertThat(engineStoppedWithError.await(getWaitDurationInSeconds().toSeconds(), TimeUnit.SECONDS))
                .describedAs("Connector should fail when a signalled table does not exist")
                .isTrue();
        assertConnectorNotRunning();
    }

    @Test
    public void chunkReadErrorFailsConnectorWhenSignalledOverJmxChannel() throws Exception {
        // Testing.Print.enable();

        // signals from external channels are processed on the signal-processor thread rather than the
        // streaming thread; the failure must still stop the connector
        populateTable();
        final CountDownLatch engineStoppedWithError = new CountDownLatch(1);
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_FAIL_ON_ERROR, true)
                .with(CommonConnectorConfig.MAX_RETRIES_ON_ERROR, 0)
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "source,jmx"),
                (success, message, error) -> {
                    if (error != null) {
                        engineStoppedWithError.countDown();
                    }
                },
                true);

        final String tableId = tableDataCollectionId();
        final String signalData = String.format(
                "{\"type\": \"INCREMENTAL\", \"data-collections\": [\"%s\"], \"additional-conditions\": [{\"data-collection\": \"%s\", \"filter\": \"no_such_column = 1\"}]}",
                tableId, tableId);

        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
        Awaitility.await().atMost(waitTimeForRecords(), TimeUnit.SECONDS)
                .until(() -> !mBeanServer.queryNames(new ObjectName("debezium.*:type=management,context=signals,*"), null).isEmpty());
        final ObjectName signalsBean = mBeanServer.queryNames(new ObjectName("debezium.*:type=management,context=signals,*"), null).iterator().next();
        mBeanServer.invoke(signalsBean, "signal",
                new Object[]{ "1", "execute-snapshot", signalData },
                new String[]{ String.class.getName(), String.class.getName(), String.class.getName() });

        // JMX notification won't trigger the actual snapshot for read-only sources; we need to insert records to bump
        // the CDC along, until the snapshot has started
        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(true);
            for (int i = 0; engineStoppedWithError.getCount() != 0 && i < ROW_COUNT * 10; i++) {
                connection.execute(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
        }

        awaitEngineFailure(engineStoppedWithError,
                "Connector should fail when an incremental snapshot chunk cannot be read, even when the signal arrived over an external channel");
        assertConnectorNotRunning();
    }

    /**
     * Consumes records until a failure is encountered. Exceptions that are propagated to the streaming thread, from out
     * of band, need the consumer to poll in order to take effect. Continuous consumption forces that poll to occur.
     */
    protected void awaitEngineFailure(CountDownLatch engineStoppedWithError, String description) {
        Awaitility.await(description).atMost(getWaitDurationInSeconds()).until(() -> {
            consumeAvailableRecords(record -> {
            });
            return engineStoppedWithError.getCount() == 0;
        });
    }

    @Test
    public void inserts() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void insertsWithKafkaSnapshotSignal() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void insertsWithoutPks() throws Exception {
        // Testing.Print.enable();

        try (JdbcConnection connection = databaseConnection()) {
            populate4PkTable(connection, noPKTableName());
        }

        startConnector();

        sendAdHocSnapshotSignal(noPKTableDataCollectionId());

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(
                expectedRecordCount,
                x -> true,
                k -> k.getInt32(returnedIdentifierName("pk1")) * 1_000 + k.getInt32(returnedIdentifierName("pk2")) * 100
                        + k.getInt32(returnedIdentifierName("pk3")) * 10 + k.getInt32(returnedIdentifierName("pk4")),
                record -> ((Struct) record.value()).getStruct("after").getInt32(valueFieldName()),
                noPKTopicName(),
                null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void insertsWithoutPksAndNull() throws Exception {
        // Testing.Print.enable();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int pk1 = 10; pk1 <= 30; pk1 += 10) {
                String pk1Str = pk1 == 10 ? "NULL" : String.valueOf(pk1);
                for (int pk2 = 1; pk2 <= 3; pk2++) {
                    String pk2Str = pk2 == 1 ? "NULL" : String.valueOf(pk2);
                    int pkSum = pk1 + pk2;
                    connection.executeWithoutCommitting(String.format(
                            "INSERT INTO %s (pk1, pk2, pk3, pk4, aa) VALUES (%s, %s, 0, 0, %s)",
                            noPKTableName(), pk1Str, pk2Str, pkSum));
                }
            }
            connection.commit();
        }

        // Go only one row at a time so that each possible window boundary with a NULL is tested: this is important for this test
        startConnector(cfg -> cfg.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1));

        sendAdHocSnapshotSignal(noPKTableDataCollectionId());

        final int expectedRecordCount = 9;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(
                expectedRecordCount,
                x -> true,
                k -> Objects.requireNonNullElse(k.getInt32(returnedIdentifierName("pk1")), 10)
                        + Objects.requireNonNullElse(k.getInt32(returnedIdentifierName("pk2")), 1),
                record -> ((Struct) record.value()).getStruct("after").getInt32(valueFieldName()),
                noPKTopicName(),
                null);
        for (int pk1 = 10; pk1 <= 30; pk1 += 10) {
            for (int pk2 = 1; pk2 <= 3; pk2++) {
                assertThat(dbChanges).contains(entry(pk1 + pk2, pk1 + pk2));
            }
        }
    }

    @Test
    public void updates() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal();

        final int batchSize = 10;
        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(
                        String.format("UPDATE %s SET aa = aa + 2000 WHERE %s > %s AND %s <= %s",
                                tableName(),
                                connection.quoteIdentifier(pkFieldName()),
                                i * batchSize,
                                connection.quoteIdentifier(pkFieldName()),
                                (i + 1) * batchSize));
                connection.commit();
            }
        }

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    public void updatesWithRestart() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        populateTable();
        consumeRecords(ROW_COUNT);
        consumedLines.clear();

        sendAdHocSnapshotSignal();

        final int batchSize = 10;
        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(
                        String.format("UPDATE %s SET aa = aa + 2000 WHERE %s > %s AND %s <= %s",
                                tableName(),
                                connection.quoteIdentifier(pkFieldName()),
                                i * batchSize,
                                connection.quoteIdentifier(pkFieldName()),
                                (i + 1) * batchSize));
                connection.commit();
            }
        }

        final int expectedRecordCount = ROW_COUNT;
        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, x -> {
                    if (recordCounter.addAndGet(x.size()) > 50 && !restarted.get()) {
                        stopConnector();
                        assertConnectorNotRunning();

                        start(connectorClass(), config);
                        waitForConnectorToStart();
                        waitForStreamingRunning();
                        restarted.set(true);
                    }
                });
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    public void updatesLargeChunk() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, ROW_COUNT));

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(String.format("UPDATE %s SET aa = aa + 2000", tableName()));
        }

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    public void snapshotOnlyWithRestart() throws Exception {
        // Testing.Print.enable();
        final int ROW_COUNT_LOCAL = ROW_COUNT * 10;
        populateTable(ROW_COUNT_LOCAL);

        final Configuration config = config()
                .with(Heartbeat.HEARTBEAT_INTERVAL_PROPERTY_NAME, 5000)
                .build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        consumedLines.clear();
        sendAdHocSnapshotSignal();

        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(ROW_COUNT_LOCAL, x -> true,
                x -> {
                    if (recordCounter.addAndGet(x.size()) > 50 && !restarted.get()) {
                        stopConnector();
                        assertConnectorNotRunning();

                        start(connectorClass(), config);
                        waitForConnectorToStart();
                        waitForStreamingRunning();
                        restarted.set(true);
                    }
                });
        for (int i = 0; i < ROW_COUNT_LOCAL; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-7716")
    public void whenSnapshotMultipleTablesAndConnectorRestartsThenOnlyNotAlreadyProcessedTableMustBeProcessed() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config()
                .with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 200)
                .build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        populateTables();
        consumeRecords(ROW_COUNT * 2);
        consumedLines.clear();

        sendAdHocSnapshotSignal(tableDataCollectionIds().toArray(new String[0]));

        final int expectedRecordCount = ROW_COUNT;
        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();

        List<SourceRecord> dbChanges = new ArrayList<>();
        consumeRecordsUntil((i, r) -> recordCounter.get() == expectedRecordCount,
                (recordsConsumed, record) -> "",
                5,
                record -> {
                    Testing.print("Record counter " + recordCounter.get());
                    if (topicNames().contains(record.topic())) { // We want to exclude the changed from signal table
                        dbChanges.add(record);
                        if (!record.topic().contains(topicName()) &&
                                recordCounter.addAndGet(1) > 150
                                && !restarted.get()) {

                            stopConnector();
                            assertConnectorNotRunning();

                            start(connectorClass(), config);
                            waitForConnectorToStart();
                            waitForStreamingRunning();
                            restarted.set(true);
                        }
                    }
                },
                false);

        Map<String, List<SourceRecord>> recordsByTopic = dbChanges.stream().collect(Collectors.groupingBy(SourceRecord::topic,
                Collectors.mapping(Function.identity(), Collectors.toList())));

        Map<Integer, Integer> dbChangesA = recordsByTopic.get(topicNames().get(0)).stream()
                .collect(Collectors.toMap(r -> ((Struct) r.key()).getInt32(pkFieldName()),
                        record -> ((Struct) record.value()).getStruct("after").getInt32(valueFieldName())));
        Map<Integer, Integer> dbChangesB = recordsByTopic.get(topicNames().get(1)).stream()
                .collect(Collectors.toMap(r -> ((Struct) r.key()).getInt32(pkFieldName()),
                        record -> ((Struct) record.value()).getStruct("after").getInt32(valueFieldName())));

        for (int i = 0; i < expectedRecordCount / 2; i++) {
            assertThat(dbChangesA).contains(entry(i + 1, i));
            assertThat(dbChangesB).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-4272")
    // Disabled due to DBZ-4350
    @SkipWhenConnectorUnderTest(check = EqualityCheck.EQUAL, value = Connector.SQL_SERVER)
    @SkipWhenConnectorUnderTest(check = EqualityCheck.EQUAL, value = Connector.DB2)
    public void snapshotPreceededBySchemaChange() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();
        waitForConnectorToStart();

        // Initiate a schema change to the table immediately before the adhoc-snapshot
        // Adds a new column to the table; this column will be dropped later in this test.
        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(alterTableAddColumnStatement(tableName()));
        }

        // Some connectors, such as PostgreSQL won't be notified of the previous schema change
        // until a DML event occurs, but regardless the incremental snapshot should succeed.
        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT;
        Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        // Initiate a schema change to the table immediately before the adhoc-snapshot
        // This schema change will drop the previously added column from above.
        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(alterTableDropColumnStatement(tableName()));
        }

        // Some connectors, such as PostgreSQL won't be notified of the previous schema change
        // until a DML event occurs, but regardless the incremental snapshot should succeed.
        sendAdHocSnapshotSignal();

        dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void snapshotWithRegexDataCollections() throws Exception {
        populateTable();
        startConnector();
        sendAdHocSnapshotSignal(".*");

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void snapshotWithRegexDataCollectionsNotExist() throws Exception {

        LogInterceptor interceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);

        populateTable();
        startConnector();
        sendAdHocSnapshotSignal(".*notExist");

        // Wait until the stop has been processed, verifying it was removed from the snapshot.
        Awaitility.await().atMost(getWaitDurationInSeconds())
                .until(() -> interceptor.containsMessage("Skipping read chunk because snapshot is not running"));

    }

    @Test
    @FixFor("DBZ-6945")
    public void snapshotWithDuplicateDataCollections() throws Exception {
        populateTable();
        startConnector();
        sendAdHocSnapshotSignal(tableDataCollectionId(), tableDataCollectionId());

        final int expectedRecordCount = ROW_COUNT;
        Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        SourceRecords sourceRecords = consumeRecordsByTopic(1, 1);
        assertTrue(Objects.isNull(sourceRecords.recordsForTopic(topicName())));

    }

    @Test
    @FixFor("DBZ-4271")
    public void stopCurrentIncrementalSnapshotWithoutCollectionsAndTakeNewNewIncrementalSnapshotAfterRestart() throws Exception {

        // Testing.Print.enable();

        final LogInterceptor interceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateTable();
        startConnector(additionalConfiguration());
        waitForStreamingRunning();

        // Send ad-hoc start incremental snapshot signal and wait for incremental snapshots to start
        sendAdHocSnapshotSignalAndWait();

        // stop ad-hoc snapshot without specifying any collections, canceling the entire incremental snapshot
        // This waits until we've received the stop signal.
        sendAdHocSnapshotStopSignalAndWait();

        // Consume any residual left-over events after stopping incremental snapshots such as open/close
        // and wait for the stop message in the connector logs
        assertThat(consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(
                interceptor, "Removed collections from incremental snapshot: ")).isTrue();

        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                    tableName(),
                    connection.quoteIdentifier(pkFieldName()),
                    2 * ROW_COUNT + 1,
                    2 * ROW_COUNT));
        }
        consumeRecords(1);

        // stop the connector
        stopConnector((r) -> interceptor.clear());

        // restart the connector
        // should start with no available records, should not have any incremental snapshot state
        startConnector();
        assertThat(interceptor.containsMessage("No incremental snapshot in progress")).isTrue();

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2 + 1;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    protected Function<Configuration.Builder, Configuration.Builder> additionalConfiguration() {
        return x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1);
    }

    @Test
    @FixFor("DBZ-4271")
    public void stopCurrentIncrementalSnapshotWithAllCollectionsAndTakeNewNewIncrementalSnapshotAfterRestart() throws Exception {

        // Testing.Print.enable();

        final LogInterceptor interceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateTable();
        startConnector(additionalConfiguration());

        // Send ad-hoc start incremental snapshot signal and wait for incremental snapshots to start
        sendAdHocSnapshotSignalAndWait();

        // stop ad-hoc snapshot without specifying any collections, canceling the entire incremental snapshot
        // This waits until we've received the stop signal.
        sendAdHocSnapshotStopSignalAndWait(tableDataCollectionId());

        // Consume any residual left-over events after stopping incremental snapshots such as open/close
        // and wait for the stop message in the connector logs
        assertThat(consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(
                interceptor, "Removing '[" + tableDataCollectionId() + "]' collections from incremental snapshot")).isTrue();

        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                    tableName(),
                    connection.quoteIdentifier(pkFieldName()),
                    2 * ROW_COUNT + 1,
                    2 * ROW_COUNT));
        }
        consumeRecords(1);

        // stop the connector
        stopConnector((r) -> interceptor.clear());

        // restart the connector
        // should start with no available records, should not have any incremental snapshot state
        startConnector();
        assertThat(interceptor.containsMessage("No incremental snapshot in progress")).isTrue();

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2 + 1;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor({ "DBZ-4271", "debezium/dbz#2636" })
    public void removeNotYetCapturedCollectionFromInProgressIncrementalSnapshot() throws Exception {
        removeCapturedCollectionFromInProgressIncrementalSnapshot(1);
    }

    @Test
    @FixFor({ "DBZ-4271", "debezium/dbz#2636" })
    public void removeStartedCapturedCollectionFromInProgressIncrementalSnapshot() throws Exception {
        removeCapturedCollectionFromInProgressIncrementalSnapshot(0);
    }

    protected void removeCapturedCollectionFromInProgressIncrementalSnapshot(int collectionIndexToRemove) throws Exception {
        final LogInterceptor interceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);

        populateTables();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 250));

        final List<String> collectionIds = tableDataCollectionIds();
        assertThat(collectionIds).hasSize(2);

        final List<String> tableNames = tableNames();
        assertThat(tableNames).hasSize(2);

        final List<String> topicNames = topicNames();
        assertThat(topicNames).hasSize(2);

        final String collectionIdToRemove = collectionIds.get(collectionIndexToRemove);
        final String tableToSnapshot = tableNames.get(1 - collectionIndexToRemove);
        final String topicToConsume = topicNames.get(1 - collectionIndexToRemove);

        // Send the start signal for all collections and stop for the selected collection.
        sendAdHocSnapshotSignal(collectionIds.toArray(new String[0]));
        sendAdHocSnapshotStopSignal(collectionIdToRemove);

        // Wait until the stop has been processed, verifying it was removed from the snapshot.
        Awaitility.await().atMost(getWaitDurationInSeconds())
                .until(() -> interceptor.containsMessage("Removing '[" + collectionIdToRemove + "]' collections from incremental snapshot"));

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableToSnapshot,
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, topicToConsume);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-4834")
    void shouldSnapshotNewlyAddedTableToIncludeListAfterRestart() throws Exception {
        // Populate the second table
        populateTables();

        // Start connector, wait until we've transitioned to streaming and stop
        // We only specify the signal table here
        startConnectorWithSnapshot(x -> mutableConfig(true, false));
        waitForConnectorToStart();

        SourceRecords snapshotRecords = consumeRecordsByTopic(ROW_COUNT);

        stopConnector();

        // Restart connector, specifying to include the populated tables
        startConnector(x -> mutableConfig(false, false));
        waitForConnectorToStart();

        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        stopConnector();
    }

    @Test
    public void snapshotNewTableWithoutCapturedSchema() throws Exception {

        populateTables();

        // Start connector and only retrieve DDL for captured tables
        startConnectorWithSnapshot(x -> mutableConfig(true, true));
        waitForConnectorToStart();

        SourceRecords snapshotRecords = consumeRecordsByTopic(ROW_COUNT);

        stopConnector();

        // Restart connector, specifying to include the populated tables which we have not captured schema for
        startConnector(x -> mutableConfig(false, true));
        waitForConnectorToStart();

        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        stopConnector();
    }

    @Test
    void testPauseDuringSnapshot() throws Exception {
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 50));
        waitForStreamingRunning();

        populateTable();
        consumeRecords(ROW_COUNT);
        consumedLines.clear();

        sendAdHocSnapshotSignal();

        List<SourceRecord> records = new ArrayList<>();
        String topicName = topicName();
        consumeRecords(100, record -> {
            if (topicName.equalsIgnoreCase(record.topic())) {
                records.add(record);
            }
        });

        sendPauseSignal();

        consumeAvailableRecords(record -> {
            if (topicName.equalsIgnoreCase(record.topic())) {
                records.add(record);
            }
        });
        int beforeResume = records.size();

        sendResumeSignal();

        final int expectedRecordCount = ROW_COUNT;
        if ((expectedRecordCount - beforeResume) > 0) {
            Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount - beforeResume);
            for (int i = beforeResume + 1; i < expectedRecordCount; i++) {
                assertThat(dbChanges).contains(entry(i + 1, i));
            }
        }
    }

    @Test
    public void snapshotWithAdditionalCondition() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        int expectedCount = 10, expectedValue = 12345678;
        populateTable();
        populateTableWithSpecificValue(2000, expectedCount, expectedValue);
        waitForCdcTransactionPropagation(3);
        consumeRecords(ROW_COUNT + expectedCount);
        consumedLines.clear();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), String.format("aa = %s", expectedValue)), "",
                tableDataCollectionId());

        final Map<Integer, SourceRecord> dbChanges = consumeRecordsMixedWithIncrementalSnapshot(expectedCount,
                x -> true, null);
        assertEquals(expectedCount, dbChanges.size());
        assertTrue(dbChanges.values().stream().allMatch(v -> (((Struct) v.value()).getStruct("after")
                .getInt32(valueFieldName())).equals(expectedValue)));
    }

    @Test
    public void snapshotWithNewAdditionalConditionsField() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        int expectedCount = 10, expectedValue = 12345678;
        populateTable();
        populateTableWithSpecificValue(2000, expectedCount, expectedValue);
        waitForCdcTransactionPropagation(3);
        consumeRecords(ROW_COUNT + expectedCount);
        consumedLines.clear();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), String.format("aa = %s", expectedValue)), "",
                tableDataCollectionId());

        final Map<Integer, SourceRecord> dbChanges = consumeRecordsMixedWithIncrementalSnapshot(expectedCount,
                x -> true, null);
        assertEquals(expectedCount, dbChanges.size());
        assertTrue(dbChanges.values().stream().allMatch(v -> (((Struct) v.value()).getStruct("after")
                .getInt32(valueFieldName())).equals(expectedValue)));
    }

    @Test
    void shouldExecuteRegularSnapshotWhenAdditionalConditionEmpty() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        final int recordsCount = ROW_COUNT;

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(), "", tableDataCollectionId());

        final Map<Integer, SourceRecord> dbChanges = consumeRecordsMixedWithIncrementalSnapshot(recordsCount,
                x -> true, null);
        assertEquals(recordsCount, dbChanges.size());
    }

    @Test
    public void snapshotWithAdditionalConditionWithRestart() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        int expectedCount = 10, expectedValue = 12345678;
        populateTable();
        populateTableWithSpecificValue(2000, expectedCount, expectedValue);
        waitForCdcTransactionPropagation(3);
        consumeRecords(ROW_COUNT + expectedCount);
        consumedLines.clear();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), String.format("aa = %s", expectedValue)), "",
                tableDataCollectionId());

        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedCount,
                x -> true, x -> {
                    if (recordCounter.addAndGet(x.size()) > 50 && !restarted.get()) {
                        stopConnector();
                        assertConnectorNotRunning();

                        start(connectorClass(), config);
                        waitForConnectorToStart();
                        waitForStreamingRunning();
                        restarted.set(true);
                    }
                });
        assertEquals(expectedCount, dbChanges.size());
        assertTrue(dbChanges.values().stream().allMatch(v -> v.equals(expectedValue)));
    }

    @Test
    public void snapshotWithSurrogateKey() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "\"aa\"", tableDataCollectionId());

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void snapshotWithAdditionalConditionWithSurrogateKey() throws Exception {
        // Testing.Print.enable();

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        int expectedCount = 10, expectedValue = 12345678;
        populateTable();
        populateTableWithSpecificValue(2000, expectedCount, expectedValue);
        waitForCdcTransactionPropagation(3);
        consumeRecords(ROW_COUNT + expectedCount);
        consumedLines.clear();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), String.format("aa = %s", expectedValue)), "\"aa\"",
                tableDataCollectionId());

        final Map<Integer, SourceRecord> dbChanges = consumeRecordsMixedWithIncrementalSnapshot(expectedCount,
                x -> true, null);
        assertEquals(expectedCount, dbChanges.size());
        assertTrue(dbChanges.values().stream().allMatch(v -> (((Struct) v.value()).getStruct("after")
                .getInt32(valueFieldName())).equals(expectedValue)));
    }

    @Test
    public void snapshotWithPhysicalRowIdentifierSurrogateKey() throws Exception {
        Optional<String> surrogateKey = physicalRowIdentifierSurrogateKey();
        Assumptions.assumeTrue(surrogateKey.isPresent(), "Physical row identifier surrogate key not provided");

        populateTable();
        startConnector();

        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "\"" + surrogateKey.get() + "\"", tableDataCollectionId());

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    public void snapshotWithAdditionalConditionWithPhysicalRowIdentifierSurrogateKey() throws Exception {
        Optional<String> surrogateKey = physicalRowIdentifierSurrogateKey();
        Assumptions.assumeTrue(surrogateKey.isPresent(), "Physical row identifier surrogate key not provided");

        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForStreamingRunning();

        int expectedCount = 10, expectedValue = 12345678;
        populateTable();
        populateTableWithSpecificValue(2000, expectedCount, expectedValue);
        waitForCdcTransactionPropagation(3);
        consumeRecords(ROW_COUNT + expectedCount);
        consumedLines.clear();

        sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map.of(tableDataCollectionId(), String.format("aa = %s", expectedValue)),
                "\"" + surrogateKey.get() + "\"",
                tableDataCollectionId());

        final Map<Integer, SourceRecord> dbChanges = consumeRecordsMixedWithIncrementalSnapshot(expectedCount,
                x -> true, null);
        assertEquals(expectedCount, dbChanges.size());
        assertTrue(dbChanges.values().stream().allMatch(v -> (((Struct) v.value()).getStruct("after")
                .getInt32(valueFieldName())).equals(expectedValue)));
    }

    @Test
    void testNotification() throws Exception {

        populateTable();
        startConnector(x -> x.with(CommonConnectorConfig.NOTIFICATION_ENABLED_CHANNELS, "sink")
                .with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, defaultIncrementalSnapshotChunkSize())
                .with(SinkNotificationChannel.NOTIFICATION_TOPIC, "io.debezium.notification"), loggingCompletion(), false);

        waitForConnectorToStart();

        waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);

        waitForStreamingRunning();

        // Send the execute-snapshot and pause signals back-to-back. Signals are handled in order, and
        // execute-snapshot starts the snapshot and reads its first chunk before returning, so the pause
        // arrives while the snapshot is still running. Consuming records first instead races the
        // snapshot: a read-only source can run to completion before the pause signal is processed,
        // making pauseSnapshot() a no-op and PAUSED never emitted.
        sendSnapshotAndPauseSignals();

        List<SourceRecord> records = new ArrayList<>();
        List<SourceRecord> notifications = new ArrayList<>();
        String topicName = topicName();

        // Wait until the PAUSED notification is actually emitted: resuming without confirming the pause
        // makes the PAUSED (and RESUMED) notifications flaky. Draining the available records keeps the
        // engine moving so the notification reaches the consumer. The wait also stops on COMPLETED, so
        // that a snapshot which finished before the pause was applied fails below with a clear message
        // instead of as a generic timeout.
        Awaitility.await("incremental snapshot to be paused")
                .atMost(getWaitDurationInSeconds())
                .pollInterval(Duration.ofMillis(200))
                .until(() -> {
                    collectRecords(consumeAvailableRecordsByTopic(), topicName, records, notifications);
                    List<String> notificationTypes = incrementalSnapshotNotificationTypes(notifications);
                    return notificationTypes.contains("PAUSED") || notificationTypes.contains("COMPLETED");
                });

        final List<String> notificationTypes = incrementalSnapshotNotificationTypes(notifications);
        assertThat(notificationTypes)
                .as("expected the snapshot to be paused while still running, got notification types %s", notificationTypes)
                .contains("PAUSED");

        sendResumeSignal();
        collectRecords(consumeRecordsByTopicUntil(incrementalSnapshotCompleted()), topicName, records, notifications);

        List<Integer> values = records.stream()
                .map(r -> ((Struct) r.value()))
                .map(getRecordValue())
                .toList();

        for (int i = 0; i < ROW_COUNT - 1; i++) {
            assertThat(values.get(i)).isEqualTo(i);
        }

        assertCorrectIncrementalSnapshotNotification(notifications);
    }

    @Test
    public void insertInsertWatermarkingStrategy() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        assertOpenCloseEventCount(rs -> {
            rs.next();
            assertThat(rs.getInt(1)).isNotZero();
        });
    }

    @Test
    public void insertDeleteWatermarkingStrategy() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_WATERMARKING_STRATEGY, "insert_delete")
                .with(CommonConnectorConfig.TOMBSTONES_ON_DELETE, false)); // Remove tombstone to avoid failure of VerifyRecord.isValid

        sendAdHocSnapshotSignal();

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                        tableName(),
                        connection.quoteIdentifier(pkFieldName()),
                        i + ROW_COUNT + 1,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);

        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        assertOpenCloseEventCount(rs -> {
            rs.next();
            assertThat(rs.getInt(1)).isZero();
        });
    }

    @Test
    @FixFor("dbz#1533")
    public void shouldNotGetStuckOnInvalidSurrogateKey() throws Exception {
        // Testing.Print.enable();

        populateTable();
        startConnector();

        // Send a snapshot signal with an INVALID surrogate key that doesn't exist in the table.
        // This should be handled gracefully - the table should be skipped with a warning
        // and the connector should NOT get stuck in a restart loop.
        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey("", "\"totally_invalid_column_name\"", tableDataCollectionId());

        // Wait to ensure the signal is processed
        waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);

        // Send a VALID snapshot signal to prove the connector is still functional
        sendAdHocSnapshotSignal();

        // Insert a streaming change to verify connector is still processing events
        try (JdbcConnection connection = databaseConnection()) {
            connection.execute(String.format("INSERT INTO %s (%s, aa) VALUES (%s, %s)",
                    tableName(),
                    connection.quoteIdentifier(pkFieldName()),
                    ROW_COUNT + 1,
                    ROW_COUNT));
        }

        // The valid signal should complete and the streaming insert should also be captured
        final int expectedRecordCount = ROW_COUNT + 1;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("debezium/dbz#1339")
    public void stoppingSingleCollectionShouldReportAbortedWithSignalId() throws Exception {
        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateTable();
        // Started with expectNoRecords = false: with the sink channel enabled the connector emits a
        // notification as soon as it starts, so assertNoRecordsToConsume() would fail.
        startConnector(x -> additionalConfiguration().apply(x)
                .with(CommonConnectorConfig.NOTIFICATION_ENABLED_CHANNELS, "sink")
                .with(SinkNotificationChannel.NOTIFICATION_TOPIC, "io.debezium.notification"),
                loggingCompletion(), false);

        waitForStreamingRunning();

        sendAdHocSnapshotSignal();

        // Heartbeats keep records flowing, so every wait is bounded to fail instead of hanging
        final Duration maxWait = Duration.ofSeconds(waitTimeForRecords() * 30L);

        // Wait until the snapshot emits data, so the collection is the current one when the stop arrives
        final SourceRecords dataRecords = consumeRecordsByTopicUntil((recordsConsumed, record) -> topicName().equals(record.topic()), maxWait);
        assertThat(dataRecords.recordsForTopic(topicName()))
                .as("snapshot data records on %s received within %s", topicName(), maxWait)
                .isNotEmpty();

        sendAdHocSnapshotStopSignal(tableDataCollectionId());

        // The snapshot may finish before the stop is processed, so either ABORTED or COMPLETED ends it
        final List<Struct> notifications = incrementalSnapshotNotifications(consumeRecordsByTopicUntil(incrementalSnapshotFinished(), maxWait));
        final List<String> types = notifications.stream().map(s -> s.getString("type")).toList();

        assertThat(types).as("incremental snapshot notification types received within %s", maxWait)
                .containsAnyOf("ABORTED", "COMPLETED");

        if (!types.contains("ABORTED")) {
            // The snapshot finished before the stop took effect; the completion still carries the start signal id
            final Struct completedNotification = notifications.stream()
                    .filter(s -> s.getString("type").equals("COMPLETED"))
                    .findFirst().get();
            assertThat(completedNotification.getString("id")).isEqualTo("ad-hoc");

            // A stopped snapshot must not report COMPLETED followed by ABORTED, so keep reading briefly to
            // tell that apart from a stop that arrived too late; ABORTED would follow in the same chunk
            final Duration drainWait = Duration.ofSeconds(waitTimeForRecords() * 3L);
            final List<String> laterTypes = incrementalSnapshotNotifications(consumeRecordsByTopicUntil(incrementalSnapshotAborted(), drainWait))
                    .stream().map(s -> s.getString("type")).toList();
            assertThat(laterTypes).as("incremental snapshot notification types received after COMPLETED").doesNotContain("ABORTED");

            Assumptions.abort("Incremental snapshot completed before the stop signal was processed");
        }

        // Consuming stops at the first ABORTED or COMPLETED, so a COMPLETED sent alongside ABORTED is caught
        // by the branch above, which is taken when COMPLETED comes first
        final Struct abortedNotification = notifications.stream()
                .filter(s -> s.getString("type").equals("ABORTED"))
                .findFirst().get();

        // The correlation id comes from the signal that started the snapshot, not from the one that stopped it
        assertThat(abortedNotification.getString("id")).isEqualTo("ad-hoc");
    }

    private void assertOpenCloseEventCount(JdbcConnection.ResultSetConsumer consumer) throws SQLException {
        try (JdbcConnection connection = databaseConnection()) {
            connection.query("SELECT count(id) from " + signalTableName() + " where type='snapshot-window-close'", consumer);
        }
    }

    protected int defaultIncrementalSnapshotChunkSize() {
        // This value is consumed only by testNotification (connector config + last_processed_key
        // assertion). It must be small: the pause signal has to be processed while the snapshot is still
        // running (pauseSnapshot() is a no-op once every chunk is done), so a small chunk keeps enough
        // chunks/windows in flight for the pause to land before the snapshot completes. A larger value
        // leaves too little runway and the PAUSED/RESUMED notifications are never emitted. Connectors that
        // need a different value override this method.
        return 1;
    }

    private static BiPredicate<Integer, SourceRecord> incrementalSnapshotCompleted() {
        return (recordsConsumed, record) -> record.topic().equals("io.debezium.notification") &&
                ((Struct) record.value()).getString("aggregate_type").equals("Incremental Snapshot") &&
                ((Struct) record.value()).getString("type").equals("COMPLETED");
    }

    private void collectRecords(SourceRecords consumed, String topicName, List<SourceRecord> records, List<SourceRecord> notifications) {
        List<SourceRecord> topicRecords = consumed.recordsForTopic(topicName);
        if (topicRecords != null) {
            records.addAll(topicRecords);
        }
        List<SourceRecord> notificationRecords = consumed.recordsForTopic("io.debezium.notification");
        if (notificationRecords != null) {
            notifications.addAll(notificationRecords);
        }
    }

    private static BiPredicate<Integer, SourceRecord> incrementalSnapshotFinished() {
        return (recordsConsumed, record) -> record.topic().equals("io.debezium.notification") &&
                ((Struct) record.value()).getString("aggregate_type").equals("Incremental Snapshot") &&
                List.of("ABORTED", "COMPLETED").contains(((Struct) record.value()).getString("type"));
    }

    private static BiPredicate<Integer, SourceRecord> incrementalSnapshotAborted() {
        return (recordsConsumed, record) -> record.topic().equals("io.debezium.notification") &&
                ((Struct) record.value()).getString("aggregate_type").equals("Incremental Snapshot") &&
                ((Struct) record.value()).getString("type").equals("ABORTED");
    }

    private static List<Struct> incrementalSnapshotNotifications(SourceRecords records) {
        final List<SourceRecord> notificationRecords = records.recordsForTopic("io.debezium.notification");
        if (notificationRecords == null) {
            return List.of();
        }
        return notificationRecords.stream()
                .map(s -> ((Struct) s.value()))
                .filter(s -> s.getString("aggregate_type").equals(IncrementalSnapshotNotificationService.INCREMENTAL_SNAPSHOT))
                .toList();
    }

    private static List<String> incrementalSnapshotNotificationTypes(List<SourceRecord> notifications) {
        return notifications.stream()
                .map(s -> ((Struct) s.value()))
                .filter(s -> IncrementalSnapshotNotificationService.INCREMENTAL_SNAPSHOT.equals(s.getString("aggregate_type")))
                .map(s -> s.getString("type"))
                .collect(Collectors.toList());
    }

    private void assertCorrectIncrementalSnapshotNotification(List<SourceRecord> notifications) {
        List<Struct> incrementalSnapshotNotification = notifications.stream().map(s -> ((Struct) s.value()))
                .filter(s -> s.getString("aggregate_type").equals("Incremental Snapshot"))
                .toList();

        List<String> types = incrementalSnapshotNotification.stream()
                .map(s -> s.getString("type"))
                .collect(Collectors.toList());

        assertThat(types).as("incremental snapshot notification types")
                .contains("STARTED", "PAUSED", "RESUMED", "IN_PROGRESS", "TABLE_SCAN_COMPLETED", "COMPLETED");

        assertThat(incrementalSnapshotNotification.stream().map(s -> s.getString("id"))
                .distinct()
                .collect(Collectors.toList())).contains("ad-hoc");

        Struct inProgress = incrementalSnapshotNotification.stream()
                .filter(s -> s.getString("type").equals("IN_PROGRESS"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No IN_PROGRESS notification found, got types: " + types));
        Map<String, String> inProgressData = inProgress.getMap("additional_data");
        assertThat(inProgressData)
                .containsEntry("current_collection_in_progress", tableDataCollectionId())
                .containsEntry("maximum_key", "1000")
                .containsEntry("last_processed_key", String.valueOf(defaultIncrementalSnapshotChunkSize()))
                .containsKey("total_rows")
                .containsKey("total_chunks")
                .containsKey("chunk_index");

        // total_rows is a best-effort estimate that varies per connector, so we assert the derived progress
        // fields are internally consistent rather than asserting an exact estimate value.
        long totalRows = Long.parseLong(inProgressData.get("total_rows"));
        long totalChunks = Long.parseLong(inProgressData.get("total_chunks"));
        long chunkIndex = Long.parseLong(inProgressData.get("chunk_index"));
        int chunkSize = defaultIncrementalSnapshotChunkSize();
        assertThat(totalChunks).isEqualTo((totalRows + chunkSize - 1) / chunkSize);
        assertThat(chunkIndex).isBetween(0L, totalChunks);

        Struct completed = incrementalSnapshotNotification.stream()
                .filter(s -> s.getString("type").equals("TABLE_SCAN_COMPLETED"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No TABLE_SCAN_COMPLETED notification found, got types: " + types));
        assertThat(completed.getMap("additional_data"))
                .containsEntry("total_rows_scanned", "1000")
                .containsKey("total_rows");
    }

    protected void sendAdHocSnapshotSignalAndWait(String... collectionIds) throws Exception {
        // Sends the adhoc snapshot signal and waits for the signal event to have been received
        if (collectionIds.length == 0) {
            sendAdHocSnapshotSignal();
        }
        else {
            sendAdHocSnapshotSignal(collectionIds);
        }

        Awaitility.await().atMost(getWaitDurationInSeconds()).until(executeSignalWaiter());
    }

    protected Callable<Boolean> executeSignalWaiter() {
        return () -> {
            final AtomicBoolean result = new AtomicBoolean(false);
            consumeAvailableRecords(r -> {
                if (r.topic().endsWith(signalTableNameSanitized())) {
                    result.set(true);
                }
            });
            return result.get();
        };
    }

    protected void sendAdHocSnapshotStopSignalAndWait(String... collectionIds) throws Exception {
        sendAdHocSnapshotStopSignal(collectionIds);

        // Wait for stop signal received and at least one incremental snapshot record
        Awaitility.await().atMost(getWaitDurationInSeconds()).until(stopSignalWaiter());
    }

    protected Callable<Boolean> stopSignalWaiter() {
        return () -> {
            final AtomicBoolean stopSignal = new AtomicBoolean(false);
            consumeAvailableRecords(r -> {
                if (r.topic().endsWith(signalTableNameSanitized())) {
                    final Struct after = ((Struct) r.value()).getStruct(Envelope.FieldName.AFTER);
                    if (after != null) {
                        final String type = after.getString(getSignalTypeFieldName());
                        if (StopSnapshot.NAME.equals(type)) {
                            stopSignal.set(true);
                        }
                    }
                }
            });
            return stopSignal.get();
        };
    }

    protected boolean consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(LogInterceptor interceptor, String stopMessage) throws Exception {
        // When an incremental snapshot is stopped, there may be some residual open/close events that
        // have been written concurrently to the signal table after the stop signal. We want to make
        // sure that those have all been read before stopping the connector.
        final AtomicBoolean stopMessageFound = new AtomicBoolean(false);
        Awaitility.await().atMost(getWaitDurationInSeconds())
                .pollDelay(5, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(() -> {
                    if (interceptor.containsMessage(stopMessage)) {
                        stopMessageFound.set(true);
                    }
                    // The stop is only applied at the next window close, so wait for it before draining
                    final int consumed = consumeAvailableRecords(r -> {
                    });
                    return stopMessageFound.get() && consumed == 0;
                });
        return stopMessageFound.get();
    }

    protected Duration getWaitDurationInSeconds() {
        return Duration.ofSeconds(60);
    }

    protected void waitForStreamingRunning() {
        // Never wait less than the default streaming wait, but allow connectors to extend it
        final Duration defaultTimeout = Duration.ofSeconds(waitTimeForRecords() * 30L);
        final Duration waitDuration = getWaitDurationInSeconds();
        final Duration timeout = waitDuration.compareTo(defaultTimeout) > 0 ? waitDuration : defaultTimeout;
        waitForStreamingRunning(connector(), server(), getStreamingNamespace(), task(), timeout);
    }
}
