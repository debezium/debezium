/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotChangeEventSource;

/**
 * Integration tests verifying {@code debezium/dbz#2804}: a PostgreSQL signal-table incremental
 * snapshot does not emit a stale {@code READ} event after a newer {@code UPDATE} event when
 * {@code incremental.snapshot.lock.table} is enabled.
 */
public class PostgresIncrementalSnapshotStaleReadIT extends AbstractAsyncEngineConnectorTest {

    private static final String TOPIC_CUSTOMERS = "test_server.s1.customers";
    private static final String LOW_PRIV_ROLE = "dbz_no_lock_user";
    private static final String LOW_PRIV_PASS = "dbz_no_lock_pass";
    private static final String SETUP_SQL = "DROP SCHEMA IF EXISTS s1 CASCADE;"
            + "CREATE SCHEMA s1;"
            + "CREATE TABLE s1.customers (id INTEGER PRIMARY KEY, first_name VARCHAR(255) NOT NULL);"
            + "CREATE TABLE s1.debezium_signal (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data VARCHAR(2048));"
            + "INSERT INTO s1.customers (id, first_name) VALUES (1001, 'Sally'), (1002, 'George');";

    @BeforeEach
    void before() throws SQLException {
        TestHelper.dropAllSchemas();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
        TestHelper.execute(SETUP_SQL);
        initializeConnectorTestFramework();
    }

    @AfterEach
    void after() {
        resetSyncStandby();
        stopConnector();
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
        dropLowPrivRole();
    }

    private static void resetSyncStandby() {
        try (var conn = TestHelper.create()) {
            conn.setAutoCommit(true);
            conn.execute("ALTER SYSTEM RESET synchronous_standby_names");
            conn.execute("ALTER SYSTEM RESET synchronous_commit");
            conn.execute("SELECT pg_reload_conf()");
        }
        catch (SQLException ignored) {
            // Best-effort cleanup so a failed test never leaves the server waiting on an absent standby.
        }
    }

    private static void dropLowPrivRole() {
        try (var conn = TestHelper.create()) {
            conn.setAutoCommit(true);
            final boolean exists = conn.queryAndMap(
                    "SELECT 1 FROM pg_roles WHERE rolname = '" + LOW_PRIV_ROLE + "'",
                    rs -> rs.next());
            if (exists) {
                conn.execute("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA s1 FROM " + LOW_PRIV_ROLE);
                conn.execute("REVOKE USAGE ON SCHEMA s1 FROM " + LOW_PRIV_ROLE);
                conn.execute("DROP ROLE " + LOW_PRIV_ROLE);
            }
        }
        catch (SQLException ignored) {
            // Best-effort cleanup.
        }
    }

    private static Configuration.Builder baseConfig() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL.getValue())
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, Boolean.FALSE)
                .with(PostgresConnectorConfig.SCHEMA_INCLUDE_LIST, "s1")
                .with(PostgresConnectorConfig.SIGNAL_DATA_COLLECTION, "s1.debezium_signal")
                .with(CommonConnectorConfig.SIGNAL_ENABLED_CHANNELS, "source")
                .with(CommonConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10);
    }

    private void awaitInitialSnapshot() throws InterruptedException {
        final var records = consumeRecordsByTopic(2);
        final List<SourceRecord> customers = records.recordsForTopic(TOPIC_CUSTOMERS);
        assertThat(customers).hasSize(2);
    }

    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    @FixFor("debezium/dbz#2804")
    void signalTableIncrementalSnapshotDoesNotEmitStaleReadDuringSyncRepCommit() throws Exception {
        final var lockLog = new LogInterceptor(PostgresSignalBasedIncrementalSnapshotChangeEventSource.class);
        final var config = baseConfig()
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TABLE, true)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TIMEOUT_MS, 300)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_MAX_RETRIES, 30)
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForDefaultReplicationSlotBeActive();
        awaitInitialSnapshot();

        final var executor = Executors.newSingleThreadExecutor();
        Future<?> writerFuture = null;
        try (var adminConn = TestHelper.create()) {
            adminConn.setAutoCommit(true);
            adminConn.execute("ALTER SYSTEM SET synchronous_commit = 'local'");
            adminConn.execute("ALTER SYSTEM SET synchronous_standby_names = 'absent_standby'");
            adminConn.execute("SELECT pg_reload_conf()");
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> {
                final var standby = adminConn.queryAndMap("SHOW synchronous_standby_names", rs -> rs.next() ? rs.getString(1) : "");
                final var commit = adminConn.queryAndMap("SHOW synchronous_commit", rs -> rs.next() ? rs.getString(1) : "");
                return "absent_standby".equals(standby) && "local".equals(commit);
            });

            writerFuture = executor.submit(() -> {
                try (var writerConn = TestHelper.create()) {
                    writerConn.setAutoCommit(false);
                    writerConn.executeWithoutCommitting(
                            "SET LOCAL synchronous_commit = 'on';"
                                    + "UPDATE s1.customers SET first_name = 'Sally-updated' WHERE id = 1001;");
                    writerConn.commit();
                }
                catch (SQLException e) {
                    throw new RuntimeException(e);
                }
            });

            final var updateRecords = consumeRecordsByTopic(1);
            final List<SourceRecord> updates = updateRecords.recordsForTopic(TOPIC_CUSTOMERS);
            assertThat(updates).hasSize(1);
            final var updateValue = (Struct) updates.get(0).value();
            assertThat(updateValue.getString(Envelope.FieldName.OPERATION)).isEqualTo(Envelope.Operation.UPDATE.code());
            assertThat(updateValue.getStruct(Envelope.FieldName.AFTER).getString("first_name")).isEqualTo("Sally-updated");

            final var syncRepCount = adminConn.queryAndMap(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'",
                    rs -> rs.next() ? rs.getInt(1) : 0);
            assertThat(syncRepCount).isEqualTo(1);

            final var visibleName = adminConn.queryAndMap(
                    "SELECT first_name FROM s1.customers WHERE id = 1001",
                    rs -> rs.next() ? rs.getString(1) : null);
            assertThat(visibleName).isEqualTo("Sally");

            adminConn.execute(
                    "INSERT INTO s1.debezium_signal (id, type, data) VALUES ('adhoc-1', 'execute-snapshot', "
                            + "'{\"data-collections\": [\"s1.customers\"], \"type\": \"incremental\"}')");

            // Wait until at least one SHARE lock timeout (55P03) happens while the writer is still held in SyncRep.
            Awaitility.await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(100))
                    .until(() -> lockLog.containsMessage("SQLState=55P03"));

            final var openWindowCountDuringHold = adminConn.queryAndMap(
                    "SELECT count(*) FROM s1.debezium_signal WHERE type = 'incremental-snapshot-window-open'",
                    rs -> rs.next() ? rs.getInt(1) : -1);
            assertThat(openWindowCountDuringHold).isZero();

            // Release SyncRep so the writer commits and becomes visible to the retrying lock transaction.
            resetSyncStandby();
            writerFuture.get(15, TimeUnit.SECONDS);

            final var seen1001 = new AtomicReference<String>();
            Awaitility.await()
                    .atMost(Duration.ofSeconds(30))
                    .pollInterval(Duration.ofMillis(100))
                    .untilAsserted(() -> {
                        if (seen1001.get() == null) {
                            final var more = consumeRecordsByTopic(2, 1);
                            final List<SourceRecord> moreCustomers = more.recordsForTopic(TOPIC_CUSTOMERS);
                            if (moreCustomers != null) {
                                for (SourceRecord record : moreCustomers) {
                                    final var value = (Struct) record.value();
                                    final var after = value.getStruct(Envelope.FieldName.AFTER);
                                    if (after != null && after.getInt32("id") == 1001
                                            && Envelope.Operation.READ.code().equals(value.getString(Envelope.FieldName.OPERATION))) {
                                        seen1001.set(after.getString("first_name"));
                                    }
                                }
                            }
                        }
                        assertThat(seen1001.get()).isEqualTo("Sally-updated");
                    });
        }
        finally {
            resetSyncStandby();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @FixFor("debezium/dbz#2804")
    void lockTimeoutAbortsWithoutRunningChunkUnlocked() throws Exception {
        final var lockLog = new LogInterceptor(PostgresSignalBasedIncrementalSnapshotChangeEventSource.class);
        final var snapshotLog = new LogInterceptor(AbstractIncrementalSnapshotChangeEventSource.class);
        final var config = baseConfig()
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TABLE, true)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TIMEOUT_MS, 200)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_MAX_RETRIES, 1)
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForDefaultReplicationSlotBeActive();
        awaitInitialSnapshot();

        try (var holderConn = TestHelper.create(); var adminConn = TestHelper.create()) {
            holderConn.setAutoCommit(false);
            adminConn.setAutoCommit(true);

            // Hold a ROW EXCLUSIVE lock on s1.customers so LOCK TABLE ... IN SHARE MODE times out with 55P03.
            holderConn.executeWithoutCommitting("UPDATE s1.customers SET first_name = 'Sally-held' WHERE id = 1001");

            adminConn.execute(
                    "INSERT INTO s1.debezium_signal (id, type, data) VALUES ('adhoc-timeout', 'execute-snapshot', "
                            + "'{\"data-collections\": [\"s1.customers\"], \"type\": \"incremental\"}')");

            Awaitility.await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(100))
                    .until(() -> snapshotLog.containsMessage("skipping and continuing streaming"));

            assertThat(lockLog.getLogEntriesThatContainsMessage("SQLState=55P03")).hasSize(1);

            final var openWindowCount = adminConn.queryAndMap(
                    "SELECT count(*) FROM s1.debezium_signal WHERE type = 'incremental-snapshot-window-open'",
                    rs -> rs.next() ? rs.getInt(1) : -1);
            assertThat(openWindowCount).isZero();

            // Verify no incremental READ event was emitted unlocked.
            final var records = consumeAvailableRecordsByTopic();
            final List<SourceRecord> customers = records.recordsForTopic(TOPIC_CUSTOMERS);
            if (customers != null) {
                for (SourceRecord record : customers) {
                    final var value = (Struct) record.value();
                    assertThat(value.getString(Envelope.FieldName.OPERATION))
                            .isNotEqualTo(Envelope.Operation.READ.code());
                }
            }

            holderConn.rollback();
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @FixFor("debezium/dbz#2804")
    void missingPrivilegeFailsImmediatelyWithoutRetryingOrRunningChunkUnlocked() throws Exception {
        final var lockLog = new LogInterceptor(PostgresSignalBasedIncrementalSnapshotChangeEventSource.class);
        try (var adminConn = TestHelper.create()) {
            adminConn.setAutoCommit(true);
            adminConn.execute("DROP ROLE IF EXISTS " + LOW_PRIV_ROLE);
            adminConn.execute("CREATE ROLE " + LOW_PRIV_ROLE + " WITH LOGIN REPLICATION PASSWORD '" + LOW_PRIV_PASS + "'");
            adminConn.execute("GRANT USAGE ON SCHEMA s1 TO " + LOW_PRIV_ROLE);
            adminConn.execute("GRANT SELECT ON s1.customers TO " + LOW_PRIV_ROLE);
            adminConn.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON s1.debezium_signal TO " + LOW_PRIV_ROLE);
            adminConn.execute("CREATE PUBLICATION dbz_publication FOR TABLE s1.customers, s1.debezium_signal");
        }

        final var config = baseConfig()
                .with(PostgresConnectorConfig.USER, LOW_PRIV_ROLE)
                .with(PostgresConnectorConfig.PASSWORD, LOW_PRIV_PASS)
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, PostgresConnectorConfig.AutoCreateMode.DISABLED.getValue())
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TABLE, true)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TIMEOUT_MS, 500)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_MAX_RETRIES, 3)
                .build();

        start(PostgresConnector.class, config);
        assertConnectorIsRunning();
        TestHelper.waitForDefaultReplicationSlotBeActive();
        awaitInitialSnapshot();

        try (var adminConn = TestHelper.create()) {
            adminConn.setAutoCommit(true);
            adminConn.execute(
                    "INSERT INTO s1.debezium_signal (id, type, data) VALUES ('adhoc-priv', 'execute-snapshot', "
                            + "'{\"data-collections\": [\"s1.customers\"], \"type\": \"incremental\"}')");

            Awaitility.await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(100))
                    .until(() -> lockLog.containsMessage("Insufficient privileges to acquire SHARE lock on table 's1.customers'"));

            assertThat(lockLog.getLogEntriesThatContainsMessage("Insufficient privileges to acquire SHARE lock on table 's1.customers'"))
                    .hasSize(1);
            assertThat(lockLog.getLogEntriesThatContainsMessage("retrying")).isEmpty();

            final var openWindowCount = adminConn.queryAndMap(
                    "SELECT count(*) FROM s1.debezium_signal WHERE type = 'incremental-snapshot-window-open'",
                    rs -> rs.next() ? rs.getInt(1) : -1);
            assertThat(openWindowCount).isZero();

            final var records = consumeAvailableRecordsByTopic();
            final List<SourceRecord> customers = records.recordsForTopic(TOPIC_CUSTOMERS);
            if (customers != null) {
                for (SourceRecord record : customers) {
                    final var value = (Struct) record.value();
                    assertThat(value.getString(Envelope.FieldName.OPERATION))
                            .isNotEqualTo(Envelope.Operation.READ.code());
                }
            }
        }
    }
}
