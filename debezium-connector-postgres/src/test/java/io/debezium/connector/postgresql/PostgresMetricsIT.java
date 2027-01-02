/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static io.debezium.junit.EqualityCheck.LESS_THAN;
import static org.assertj.core.api.Assertions.assertThat;

import java.lang.management.ManagementFactory;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import javax.management.InstanceNotFoundException;
import javax.management.MBeanServer;
import javax.management.openmbean.TabularData;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.connector.postgresql.junit.SkipWhenDecoderPluginNameIsNot;
import io.debezium.doc.FixFor;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.pipeline.AbstractMetricsTest;

/**
 * @author Chris Cranford
 * @author Mario Fiore Vitale
 */
public class PostgresMetricsIT extends AbstractMetricsTest<PostgresConnector> {

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresMetricsIT.class);

    private static final String INIT_STATEMENTS = "CREATE TABLE simple (pk SERIAL NOT NULL, val INT NOT NULL, PRIMARY KEY(pk)); "
            + "ALTER TABLE simple REPLICA IDENTITY FULL;";
    private static final String INSERT_STATEMENTS = "INSERT INTO simple (val) VALUES (25); "
            + "INSERT INTO simple (val) VALUES (50);";

    @Override
    protected Class<PostgresConnector> getConnectorClass() {
        return PostgresConnector.class;
    }

    @Override
    protected String connector() {
        return "postgres";
    }

    @Override
    protected String server() {
        return "test_server";
    }

    @Override
    protected Configuration.Builder config() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.ALWAYS)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE);
    }

    protected Configuration.Builder noSnapshot(Configuration.Builder config) {
        return config.with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA);
    }

    @Override
    protected void executeInsertStatements() {
        TestHelper.execute(INSERT_STATEMENTS);
    }

    @Override
    protected String tableName() {
        return "public.simple";
    }

    @Override
    protected long expectedEvents() {
        return 2L;
    }

    @Override
    protected boolean snapshotCompleted() {
        return false;
    }

    @BeforeEach
    void before() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropAllSchemas();

        TestHelper.execute(INIT_STATEMENTS);
    }

    @AfterEach
    void after() throws Exception {
        stopConnector();
    }

    @Test
    @FixFor("debezium/dbz#3417")
    public void shouldReportNoRemainingTablesWhenSignalDataCollectionIsConfigured() throws Exception {
        TestHelper.execute("CREATE TABLE debezium_signal (id varchar(42) PRIMARY KEY, type varchar(32), data varchar(2048));");

        start(config -> config.with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, "public.debezium_signal"));
        waitForStreamingRunning(connector(), server());

        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
        assertThat(mBeanServer.getAttribute(getSnapshotMetricsObjectName(), "TotalTableCount")).isEqualTo(2);
        assertThat(mBeanServer.getAttribute(getSnapshotMetricsObjectName(), "RemainingTableCount")).isEqualTo(0);
    }

    @Test
    @FixFor("debezium/dbz#2624")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Only supported on PgOutput")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 14, minor = 0, reason = "Message not supported for PG version < 14")
    public void shouldUpdateStreamingMetricsForNonTransactionalLogicalMessage() throws Exception {
        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();

        start(PostgresConnector.class, noSnapshot(config()).build());
        waitForStreamingRunning(connector(), server());

        TestHelper.execute("SELECT pg_logical_emit_message(false, 'metrics', 'non-transactional');");

        Awaitility.await()
                .alias("non-transactional logical message metrics did not match expected values")
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertIncludedLogicalMessageMetrics(mBeanServer);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "NumberOfCommittedTransactions")).isEqualTo(0L);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "LastTransactionId")).isNull();
                });
    }

    @Test
    @FixFor("debezium/dbz#2624")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Only supported on PgOutput")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 14, minor = 0, reason = "Message not supported for PG version < 14")
    public void shouldUpdateStreamingMetricsForTransactionalLogicalMessage() throws Exception {
        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();

        start(PostgresConnector.class, noSnapshot(config()).build());
        waitForStreamingRunning(connector(), server());

        TestHelper.execute("SELECT pg_logical_emit_message(true, 'metrics', 'transactional');");

        Awaitility.await()
                .alias("transactional logical message metrics did not match expected values")
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertIncludedLogicalMessageMetrics(mBeanServer);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "NumberOfCommittedTransactions")).isEqualTo(1L);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "LastTransactionId")).isNotNull();
                });
    }

    @Test
    @FixFor("debezium/dbz#2624")
    @SkipWhenDecoderPluginNameIsNot(value = SkipWhenDecoderPluginNameIsNot.DecoderPluginName.PGOUTPUT, reason = "Only supported on PgOutput")
    @SkipWhenDatabaseVersion(check = LESS_THAN, major = 14, minor = 0, reason = "Message not supported for PG version < 14")
    public void shouldUpdateStreamingMetricsForFilteredLogicalMessage() throws Exception {
        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();

        start(PostgresConnector.class, noSnapshot(config())
                .with(PostgresConnectorConfig.LOGICAL_DECODING_MESSAGE_PREFIX_EXCLUDE_LIST, "filtered")
                .build());
        waitForStreamingRunning(connector(), server());

        TestHelper.execute("SELECT pg_logical_emit_message(false, 'filtered', 'filtered');");

        Awaitility.await()
                .alias("filtered logical message metrics did not match expected values")
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "TotalNumberOfEventsSeen")).isEqualTo(1L);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "TotalNumberOfLogicalMessageEventsSeen")).isEqualTo(1L);
                    assertThat((Long) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "MilliSecondsSinceLastEvent")).isGreaterThanOrEqualTo(0L);
                    assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "NumberOfEventsFiltered")).isEqualTo(1L);
                });
    }

    private void assertIncludedLogicalMessageMetrics(MBeanServer mBeanServer) throws Exception {
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "TotalNumberOfEventsSeen")).isEqualTo(1L);
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "TotalNumberOfLogicalMessageEventsSeen")).isEqualTo(1L);
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "LastEvent")).isNotNull();
        assertThat((Long) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "MilliSecondsSinceLastEvent")).isGreaterThanOrEqualTo(0L);

        assertThat((Long) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "MilliSecondsBehindSource")).isNotEqualTo(-1L);

        final TabularData sourceEventPosition = (TabularData) mBeanServer.getAttribute(
                getStreamingMetricsObjectName(), "SourceEventPosition");
        assertThat(sourceEventPosition.isEmpty()).isFalse();
    }

    @Test
    public void oneRecordInQueue() throws Exception {
        // Testing.Print.enable();
        final MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
        executeInsertStatements();
        final CountDownLatch step1 = new CountDownLatch(1);
        final CountDownLatch step2 = new CountDownLatch(1);

        Configuration.Builder configBuilder = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.TRUE)
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE, 10)
                .with(PostgresConnectorConfig.MAX_BATCH_SIZE, 1)
                .with(PostgresConnectorConfig.POLL_INTERVAL_MS, 100L)
                .with(PostgresConnectorConfig.MAX_QUEUE_SIZE_IN_BYTES, 10000L);
        start(PostgresConnector.class, configBuilder.build(), loggingCompletion(), null, x -> {
            LOGGER.info("Record '{}' arrived", x);
            step1.countDown();
            try {
                step2.await(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS);
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            LOGGER.info("Record processing completed");
        }, true);

        waitForStreamingRunning(connector(), server());
        executeInsertStatements();
        LOGGER.info("Waiting for the first record to arrive");
        step1.await(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS);
        LOGGER.info("First record arrived");

        // One record is read from queue and reading is blocked
        // Second record should stay in queue
        Awaitility.await()
                .alias("MBean attribute was not an expected value")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> {
                    long value = (long) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "CurrentQueueSizeInBytes");
                    return value > 0;
                });
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "CurrentQueueSizeInBytes")).isNotEqualTo(0L);

        LOGGER.info("Wait for the queue to contain second record");
        Awaitility.await()
                .alias("MBean attribute was not an expected value")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> {
                    int value = (int) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "QueueRemainingCapacity");
                    return value == 9;
                });
        LOGGER.info("Wait for second record to be in queue");
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "QueueRemainingCapacity")).isEqualTo(9);

        LOGGER.info("Empty queue");
        step2.countDown();

        LOGGER.info("Wait for queue to be empty");
        Awaitility.await()
                .alias("MBean attribute was not an expected value")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(TestHelper.waitTimeForRecords() * 5, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> {
                    long value = (long) mBeanServer.getAttribute(getStreamingMetricsObjectName(), "CurrentQueueSizeInBytes");
                    return value == 0;
                });
        assertThat(mBeanServer.getAttribute(getStreamingMetricsObjectName(), "CurrentQueueSizeInBytes")).isEqualTo(0L);
        stopConnector();
    }

}
