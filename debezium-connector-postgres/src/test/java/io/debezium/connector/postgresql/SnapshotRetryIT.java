/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.relational.RelationalDatabaseConnectorConfig;

/**
 * Integration tests for the snapshot retry feature (DDD-59 / DBZ-2297).
 * <p>
 * Each test inserts rows into a table, starts a connector with {@code snapshot.retry.max > 0},
 * and, once a snapshot read is in progress, mutates every row and terminates the snapshot
 * backend via {@code pg_terminate_backend} (in that order). The connector must recover and
 * complete the snapshot with every row captured exactly once, the correct FIRST / LAST snapshot
 * markers exactly once each, and the original pre-mutation row values. The data-value
 * assertion verifies that {@code connectionPoolConnectionCreated} is invoked on retry:
 * without pin re-application the retried attempt reads under a fresh MVCC snapshot and
 * sees the mutated values.
 * <p>
 * The replication slot is created by the connector (not preempted in the test fixture) so
 * that {@code slotCreatedInfo} is populated and the exported-snapshot pin branch of
 * {@link PostgresSnapshotChangeEventSource#connectionPoolConnectionCreated} is exercised
 * when the connection is re-pinned after the retry.
 */
public class SnapshotRetryIT extends AbstractAsyncEngineConnectorTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(SnapshotRetryIT.class);

    private static final String TABLE_NAME = "snapshot_retry_test";
    private static final String QUALIFIED_TABLE_NAME = "public." + TABLE_NAME;
    private static final int ROW_COUNT = 2_000;
    private static final int BATCH_SIZE = 50;
    private static final int QUEUE_SIZE = 100;
    private static final int FETCH_SIZE = 50;
    private static final long KILL_TIMEOUT_SECONDS = 60;
    private static final String ORIGINAL_PREFIX = "row-";
    private static final String MUTATED_PREFIX = "mutated-";

    private PostgresConnection connection;

    @BeforeEach
    public void beforeEach() throws Exception {
        TestHelper.dropAllSchemas();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();

        // The replication slot is intentionally NOT created in the fixture: when a pre-existing
        // slot is found, PostgresConnectorTask#tryToCreateSlot leaves slotCreatedInfo null and
        // connectionPoolConnectionCreated returns early without SET TRANSACTION SNAPSHOT, so the
        // pin re-application path would not be exercised by the retry.
        TestHelper.createPublicationForAllTables();
        initializeConnectorTestFramework();

        connection = TestHelper.create();
        createAndPopulateTable();
    }

    @AfterEach
    public void afterEach() throws Exception {
        stopConnector();
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    @FixFor("dbz#2297")
    public void shouldRetryAndCompleteSnapshotSingleThreaded() throws Exception {
        runRetryTest(1);
    }

    @Test
    @FixFor("dbz#2297")
    public void shouldRetryAndCompleteSnapshotMultiThreaded() throws Exception {
        runRetryTest(2);
    }

    private void runRetryTest(int snapshotMaxThreads) throws Exception {
        final Configuration config = TestHelper.defaultConfig()
                .with(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST, QUALIFIED_TABLE_NAME)
                .with(RelationalDatabaseConnectorConfig.SNAPSHOT_RETRY_MAX, 3)
                .with(RelationalDatabaseConnectorConfig.SNAPSHOT_RETRY_DELAY_MS, 500)
                .with(CommonConnectorConfig.SNAPSHOT_MAX_THREADS, snapshotMaxThreads)
                // Keep the queue and the fetch size far below the table size. The records are not consumed until
                // the backend has been terminated, so the snapshot read blocks on the full queue with most of
                // the rows still to be fetched, regardless of how fast the database serves them.
                .with(CommonConnectorConfig.MAX_BATCH_SIZE, BATCH_SIZE)
                .with(CommonConnectorConfig.MAX_QUEUE_SIZE, QUEUE_SIZE)
                .with(CommonConnectorConfig.SNAPSHOT_FETCH_SIZE, FETCH_SIZE)
                .build();

        // A latch that the killer thread uses to signal that it terminated a backend.
        final CountDownLatch killed = new CountDownLatch(1);
        final AtomicBoolean stopKiller = new AtomicBoolean(false);

        // Start a background thread that watches pg_stat_activity for the snapshot SELECT, mutates
        // every row and commits, and only then terminates the backend. Committing the UPDATE before
        // the kill makes the ordering strict: the retried read starts after the mutation has been
        // committed, so a retry that imports the same exported snapshot still sees ORIGINAL_PREFIX,
        // while a retry that runs under a fresh MVCC snapshot sees MUTATED_PREFIX.
        final Thread killer = new Thread(() -> {
            try (PostgresConnection monitor = TestHelper.create();
                    PostgresConnection mutator = TestHelper.create()) {
                while (!stopKiller.get()) {
                    try {
                        int snapshotBackend = findSnapshotBackend(monitor);
                        if (snapshotBackend > 0) {
                            mutator.execute("UPDATE " + QUALIFIED_TABLE_NAME
                                    + " SET data = '" + MUTATED_PREFIX + "' || id");
                            int terminated = terminateSnapshotBackend(monitor);
                            if (terminated > 0) {
                                LOGGER.info("Mutated rows and terminated {} snapshot backend(s)", terminated);
                                killed.countDown();
                                return;
                            }
                        }
                    }
                    catch (SQLException e) {
                        LOGGER.debug("Monitor query failed, retrying", e);
                    }
                    Thread.sleep(50);
                }
            }
            catch (Exception e) {
                LOGGER.warn("Killer thread failed", e);
            }
        }, "snapshot-killer");
        killer.setDaemon(true);
        killer.start();

        try {
            start(PostgresConnector.class, config);
            assertConnectorIsRunning();

            // The snapshot cannot finish before the records are consumed, so the read is still in progress
            // when the killer thread mutates the rows and terminates the backend.
            assertThat(killed.await(KILL_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                    .as("rows were mutated and backend was terminated during snapshot")
                    .isTrue();

            final SourceRecords allRecords = consumeRecordsByTopic(ROW_COUNT);
            final List<SourceRecord> tableRecords = allRecords.recordsForTopic(
                    TestHelper.topicName(QUALIFIED_TABLE_NAME));

            assertThat(tableRecords).as("all rows captured").hasSize(ROW_COUNT);

            // The retry should have handled the terminated backend and let the snapshot complete.
            waitForSnapshotToBeCompleted("postgres", TestHelper.TEST_SERVER);

            // No duplicate keys
            final Set<Integer> keys = new HashSet<>();
            for (SourceRecord record : tableRecords) {
                Struct key = (Struct) record.key();
                int id = key.getInt32("id");
                assertThat(keys.add(id))
                        .as("duplicate key id=%d", id)
                        .isTrue();
            }

            // Exactly one FIRST and exactly one LAST marker across all records
            assertExactlyOneFirstAndLastMarker(tableRecords);

            // Every row's data value is the original value, not the concurrent update. This asserts that
            // the retry imported the same exported snapshot as the first attempt (consistent read view)
            // rather than running under a fresh MVCC snapshot that would have seen the mutated rows.
            assertAllDataValuesAreOriginal(tableRecords);
        }
        finally {
            stopKiller.set(true);
            killer.interrupt();
            killer.join(5_000);
        }
    }

    private void createAndPopulateTable() throws SQLException {
        connection.execute("DROP TABLE IF EXISTS " + QUALIFIED_TABLE_NAME);
        connection.execute("CREATE TABLE " + QUALIFIED_TABLE_NAME
                + " (id integer PRIMARY KEY, data text)");
        try (PreparedStatement ps = connection.connection()
                .prepareStatement("INSERT INTO " + QUALIFIED_TABLE_NAME + " VALUES (?, ?)")) {
            for (int i = 1; i <= ROW_COUNT; i++) {
                ps.setInt(1, i);
                ps.setString(2, ORIGINAL_PREFIX + i);
                ps.addBatch();
                if (i % 500 == 0) {
                    ps.executeBatch();
                }
            }
            ps.executeBatch();
        }
        connection.commit();
    }

    /**
     * Returns the number of snapshot backends currently reading our test table. The read is cursor
     * based, so between two fetches the backend is reported as 'idle in transaction' with the
     * SELECT still being its current statement. Only the data SELECT projects the "data" column,
     * which tells it apart from the chunk boundary queries that run on the main connection.
     */
    private int findSnapshotBackend(PostgresConnection monitor) throws SQLException {
        String sql = "SELECT COUNT(*) FROM pg_stat_activity "
                + "WHERE pid <> pg_backend_pid() "
                + "AND state IN ('active', 'idle in transaction') "
                + "AND query LIKE 'SELECT %\"data\"%" + TABLE_NAME + "%' "
                + "AND query NOT LIKE '%pg_stat_activity%'";
        try (java.sql.Statement stmt = monitor.connection().createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getInt(1);
            }
            return 0;
        }
    }

    /**
     * Terminates one snapshot backend reading our test table. Returns the number terminated.
     */
    private int terminateSnapshotBackend(PostgresConnection monitor) throws SQLException {
        String sql = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                + "WHERE pid <> pg_backend_pid() "
                + "AND state IN ('active', 'idle in transaction') "
                + "AND query LIKE 'SELECT %\"data\"%" + TABLE_NAME + "%' "
                + "AND query NOT LIKE '%pg_stat_activity%' "
                + "LIMIT 1";
        try (java.sql.Statement stmt = monitor.connection().createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            int count = 0;
            while (rs.next()) {
                if (rs.getBoolean(1)) {
                    count++;
                }
            }
            return count;
        }
    }

    /**
     * Asserts that exactly one record is tagged FIRST (or FIRST_IN_DATA_COLLECTION) and exactly
     * one is tagged LAST (or LAST_IN_DATA_COLLECTION). Counting both across the full stream
     * detects a retry that re-emits a FIRST/LAST pair, which a two-endpoint check would miss.
     */
    private void assertExactlyOneFirstAndLastMarker(List<SourceRecord> records) {
        assertThat(records).isNotEmpty();

        int firstCount = 0;
        int lastCount = 0;
        for (SourceRecord record : records) {
            Struct source = ((Struct) record.value()).getStruct(Envelope.FieldName.SOURCE);
            String marker = source.getString("snapshot");
            if ("first".equals(marker) || "first_in_data_collection".equals(marker)) {
                firstCount++;
            }
            if ("last".equals(marker) || "last_in_data_collection".equals(marker)) {
                lastCount++;
            }
        }

        assertThat(firstCount).as("exactly one FIRST snapshot marker").isEqualTo(1);
        assertThat(lastCount).as("exactly one LAST snapshot marker").isEqualTo(1);
    }

    /**
     * Asserts that every record's {@code data} column carries the original pre-mutation value.
     * A retry that did not re-apply the exported-snapshot pin runs under a fresh MVCC snapshot
     * and would see the concurrent UPDATE applied between the kill and the consumption; a
     * correctly pinned retry imports the same snapshot as the first attempt and sees the
     * original values.
     */
    private void assertAllDataValuesAreOriginal(List<SourceRecord> records) {
        for (SourceRecord record : records) {
            Struct value = (Struct) record.value();
            Struct after = value.getStruct(Envelope.FieldName.AFTER);
            Struct key = (Struct) record.key();
            int id = key.getInt32("id");
            String data = after.getString("data");
            assertThat(data)
                    .as("data for id=%d should be the pinned snapshot value, not the concurrent update", id)
                    .isEqualTo(ORIGINAL_PREFIX + id);
        }
    }
}
