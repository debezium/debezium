/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static io.debezium.junit.EqualityCheck.LESS_THAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIsNot;
import io.debezium.doc.FixFor;
import io.debezium.heartbeat.DatabaseHeartbeatImpl;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.signal.actions.AbstractSnapshotSignal;
import io.debezium.pipeline.signal.actions.snapshotting.ExecuteSnapshot;
import io.debezium.pipeline.signal.actions.snapshotting.StopSnapshot;
import io.debezium.pipeline.signal.channels.KafkaSignalChannel;
import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotChangeEventSource;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.util.Strings;

@SkipWhenDatabaseVersion(check = LESS_THAN, major = 13, minor = 0, reason = "Function pg_current_snapshot() not supported until PostgreSQL 13")
public class ReadOnlyIncrementalSnapshotIT extends IncrementalSnapshotIT {

    private final LogInterceptor executeSignalInterceptor = new LogInterceptor(ExecuteSnapshot.class);
    private final LogInterceptor stopSignalInterceptor = new LogInterceptor(StopSnapshot.class);

    @Override
    protected Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, PostgresConnectorConfig.SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "kafka")
                .with(PostgresConnectorConfig.READ_ONLY_CONNECTION, true)
                .with(KafkaSignalChannel.BOOTSTRAP_SERVERS, kafkaCluster.getBootstrapServers())
                .with(KafkaSignalChannel.SIGNAL_TOPIC, getSignalsTopic())
                .with(CommonConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5)
                .with(RelationalDatabaseConnectorConfig.MSG_KEY_COLUMNS, "s1.a42:pk1,pk2,pk3,pk4")
                // DBZ-4272 required to allow dropping columns just before an incremental snapshot
                .with("database.autosave", "conservative");
    }

    @Override
    protected Configuration.Builder mutableConfig(boolean signalTableOnly, boolean storeOnlyCapturedDdl) {
        final String tableIncludeList;
        if (signalTableOnly) {
            tableIncludeList = "s1.b";
        }
        else {
            tableIncludeList = "s1.a,s1.b";
        }
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, PostgresConnectorConfig.SnapshotMode.NO_DATA.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(CommonConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "kafka")
                .with(PostgresConnectorConfig.READ_ONLY_CONNECTION, true)
                .with(KafkaSignalChannel.BOOTSTRAP_SERVERS, kafkaCluster.getBootstrapServers())
                .with(KafkaSignalChannel.SIGNAL_TOPIC, getSignalsTopic())
                .with(RelationalDatabaseConnectorConfig.MSG_KEY_COLUMNS, "s1.a42:pk1,pk2,pk3,pk4")
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, tableIncludeList)
                // DBZ-4272 required to allow dropping columns just before an incremental snapshot
                .with("database.autosave", "conservative");
    }

    @Override
    protected void sendAdHocSnapshotSignal(String... dataCollectionIds) {

        try {
            sendKafkaSignal(adHocSnapshotSignalValue(dataCollectionIds));
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send signal", e);
        }
    }

    private static String adHocSnapshotSignalValue(String... dataCollectionIds) {
        return String.format(
                "{\"id\":\"ad-hoc\", \"type\":\"execute-snapshot\",\"data\": {\"data-collections\": [\"%s\"], \"type\": \"INCREMENTAL\"}}",
                String.join("\",\"", dataCollectionIds));
    }

    @Override
    protected void sendSnapshotAndPauseSignals() {
        try {
            // One producer for both signals: the pause is appended right after the execute-snapshot in
            // the same partition, instead of paying the initialisation of a second producer which can
            // delay it past the end of a fast read-only snapshot.
            sendKafkaSignals(
                    adHocSnapshotSignalValue(tableDataCollectionId()),
                    "{\"type\":\"pause-snapshot\",\"data\": {\"type\": \"INCREMENTAL\"}}");
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send signals", e);
        }
    }

    @Override
    protected void sendAdHocSnapshotStopSignal(String... dataCollectionIds) {

        String signalValue = "{\"type\":\"stop-snapshot\",\"data\": {\"type\": \"INCREMENTAL\"}}";

        if (dataCollectionIds.length > 0) {

            signalValue = String.format(
                    "{\"type\":\"stop-snapshot\",\"data\": {\"data-collections\": [\"%s\"], \"type\": \"INCREMENTAL\"}}",
                    String.join(",", dataCollectionIds));
        }

        try {
            sendKafkaSignal(signalValue);
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send signal", e);
        }
    }

    @Override
    protected void sendPauseSignal() {
        try {
            sendKafkaSignal("{\"type\":\"pause-snapshot\",\"data\": {\"type\": \"INCREMENTAL\"}}");
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send resume signal", e);
        }
    }

    @Override
    protected void sendResumeSignal() {
        try {
            sendKafkaSignal("{\"type\":\"resume-snapshot\",\"data\": {\"type\": \"INCREMENTAL\"}}");
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send pause signal", e);
        }
    }

    @Override
    protected void sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey(String additionalCondition, String surrogateKey,
                                                                                  AbstractSnapshotSignal.SnapshotType snapshotType,
                                                                                  String... dataCollectionIds) {
        final String dataCollectionIdsList = Arrays.stream(dataCollectionIds)
                .map(x -> '"' + x + '"')
                .collect(Collectors.joining(", "));

        String signalValue;
        if (!Strings.isNullOrEmpty(additionalCondition) && !Strings.isNullOrEmpty(surrogateKey)) {
            signalValue = String.format(
                    "{\"type\":\"execute-snapshot\",\"data\": {\"type\": \"%s\",\"data-collections\": [%s], \"additional-conditions\": [%s], \"surrogate-key\": %s}}",
                    snapshotType.toString(), dataCollectionIdsList, additionalCondition, surrogateKey);
        }
        else if (!Strings.isNullOrEmpty(additionalCondition)) {
            signalValue = String.format(
                    "{\"type\":\"execute-snapshot\",\"data\": {\"type\": \"%s\",\"data-collections\": [%s], \"additional-conditions\": [%s]}}",
                    snapshotType.toString(), dataCollectionIdsList, additionalCondition);
        }
        else if (!Strings.isNullOrEmpty(surrogateKey)) {
            signalValue = String.format(
                    "{\"type\":\"execute-snapshot\",\"data\": {\"type\": \"%s\",\"data-collections\": [%s], \"surrogate-key\": %s}} `",
                    snapshotType.toString(), dataCollectionIdsList, surrogateKey);
        }
        else {
            signalValue = String.format(
                    "{\"type\":\"execute-snapshot\",\"data\": {\"type\": \"%s\",\"data-collections\": [%s]}}",
                    snapshotType.toString(), dataCollectionIdsList);
        }

        try {
            logger.info("Sending signal with message {}", signalValue);
            sendKafkaSignal(signalValue);
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to send signal", e);
        }
    }

    @Override
    protected void sendAdHocSnapshotSignalWithAdditionalConditionsWithSurrogateKey(Map<String, String> additionalConditions, String surrogateKey,
                                                                                   AbstractSnapshotSignal.SnapshotType snapshotType,
                                                                                   String... dataCollectionIds) {

        sendAdHocSnapshotSignalWithAdditionalConditionWithSurrogateKey(buildAdditionalConditions(additionalConditions), surrogateKey, snapshotType, dataCollectionIds);
    }

    @Override
    protected Callable<Boolean> executeSignalWaiter() {
        return () -> executeSignalInterceptor.containsMessage("Requested 'INCREMENTAL' snapshot of data collections");
    }

    @Override
    protected Callable<Boolean> stopSignalWaiter() {
        return () -> stopSignalInterceptor.containsMessage("Requested stop of snapshot");
    }

    @Test
    @Override
    public void insertInsertWatermarkingStrategy() throws Exception {
        // test has not to be executed on read only
    }

    @Test
    @Override
    public void insertDeleteWatermarkingStrategy() throws Exception {
        // test has not to be executed on read only
    }

    @Test
    @Override
    public void snapshotPartitionedTable() throws Exception {
        super.snapshotPartitionedTable();
    }

    @Test
    @FixFor("DBZ-9016")
    public void processingOfMessagesShouldHappenOnlyWhenSnapshotIsRunning() throws Exception {
        // Testing.Print.enable();

        LogInterceptor logInterceptor = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);
        populate4PkTable();
        startConnector();

        sendAdHocSnapshotSignal("s1.a4");

        Thread.sleep(5000);
        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(false);
            for (int i = 0; i < ROW_COUNT; i++) {
                final int id = i + ROW_COUNT + 1;
                final int pk1 = id / 1000;
                final int pk2 = (id / 100) % 10;
                final int pk3 = (id / 10) % 10;
                final int pk4 = id % 10;
                connection.executeWithoutCommitting(String.format("INSERT INTO %s (pk1, pk2, pk3, pk4, aa) VALUES (%s, %s, %s, %s, %s)",
                        "s1.a4",
                        pk1,
                        pk2,
                        pk3,
                        pk4,
                        i + ROW_COUNT));
            }
            connection.commit();
        }

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(
                expectedRecordCount,
                x -> true,
                k -> k.getInt32("pk1") * 1_000 + k.getInt32("pk2") * 100 + k.getInt32("pk3") * 10 + k.getInt32("pk4"),
                record -> ((Struct) record.value()).getStruct("after").getInt32(valueFieldName()),
                "test_server.s1.a4",
                null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        try (JdbcConnection connection = databaseConnection()) {
            connection.setAutoCommit(true);
            for (int i = ROW_COUNT; i < ROW_COUNT * 2; i++) {
                final int id = i + ROW_COUNT + 1;
                final int pk1 = id / 1000;
                final int pk2 = (id / 100) % 10;
                final int pk3 = (id / 10) % 10;
                final int pk4 = id % 10;
                connection.execute(String.format("INSERT INTO %s (pk1, pk2, pk3, pk4, aa) VALUES (%s, %s, %s, %s, %s)",
                        "s1.a4",
                        pk1,
                        pk2,
                        pk3,
                        pk4,
                        i + ROW_COUNT));
            }
        }

        for (int i = 0; i < ROW_COUNT; i++) {
            assertThat(dbChanges).contains(entry(i + ROW_COUNT + 1, i + ROW_COUNT));
        }

        assertThat(logInterceptor.countOccurrences("Skipping read chunk because snapshot is not running")).isEqualTo(0L);

    }

    @Test
    @FixFor("debezium/dbz#1438")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Only pgoutput delivers logical decoding messages")
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    public void snapshotShouldCompleteWhenHeartbeatEmitsNonTransactionalMessage() throws Exception {
        populateTable();

        startConnector(x -> x.with(Heartbeat.HEARTBEAT_INTERVAL_PROPERTY_NAME, 100)
                .with(DatabaseHeartbeatImpl.HEARTBEAT_ACTION_QUERY_PROPERTY_NAME, "SELECT pg_logical_emit_message(false, 'heartbeat', now()::varchar)"),
                loggingCompletion(), false);

        sendAdHocSnapshotSignal(tableDataCollectionId());

        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Override
    protected void assertExpectedRecordsEnumPk(List<String> enumValues) throws InterruptedException {

        waitForAvailableRecords(5000, TimeUnit.SECONDS);

        final var records = consumeRecordsByTopic(enumValues.size()).allRecordsInOrder();
        for (int i = 0; i < enumValues.size(); i++) {
            var record = records.get(i);
            assertThat(((Struct) record.key()).getString("pk")).isEqualTo(enumValues.get(i));
            assertThat(((Struct) record.value()).getStruct("after").getInt32("aa")).isEqualTo(i);
        }
    }

    @Override
    protected Function<Configuration.Builder, Configuration.Builder> additionalConfiguration() {
        return x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1)
                .with(Heartbeat.HEARTBEAT_INTERVAL_PROPERTY_NAME, 5000);
    }
}
