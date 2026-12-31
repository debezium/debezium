/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;

/**
 * Verifies that schema change events contain the start time and the session time zone of the DDL statement, and that they
 * are sufficient to reproduce the values that the statement stored in existing rows.
 */
public abstract class BinlogDdlStatementContextIT<C extends SourceConnector> extends AbstractBinlogConnectorIT<C> {

    // 2025-12-31 in UTC, but already 2026-01-01 at +09:00
    private static final String STATEMENT_TIME = "1767225599.123456";

    private static final Path SCHEMA_HISTORY_PATH = Files.createTestingPath("file-schema-history-ddl-statement-context.txt").toAbsolutePath();
    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("ddlcontext", "empty").withDbHistoryPath(SCHEMA_HISTORY_PATH);

    @BeforeEach
    void beforeEach() throws Exception {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    private void startConnector() throws InterruptedException {
        start(getConnectorClass(), DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .build());
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName(), getStreamingNamespace());
    }

    @Test
    void shouldContainStartTimeOfStatementThatWaitedForLock() throws Exception {
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName());
                BinlogTestConnection blocker = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1), (2)");
            startConnector();

            blocker.setAutoCommit(false);
            blocker.query("SELECT * FROM t", rs -> {
            });
            final CompletableFuture<Void> unlock = CompletableFuture.runAsync(() -> {
                try {
                    blocker.commit();
                }
                catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }, CompletableFuture.delayedExecutor(2, TimeUnit.SECONDS));

            connection.execute("SET time_zone = '+09:00'",
                    "ALTER TABLE t ADD COLUMN c TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), "
                            + "ADD COLUMN d DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), ALGORITHM=COPY");
            unlock.get(10, TimeUnit.SECONDS);

            final Struct value = consumeDdl("ALTER TABLE t ");
            final List<Long> stored = microseconds(connection, "SELECT UNIX_TIMESTAMP(c) FROM t");
            assertThat(stored).hasSize(2).containsOnly(value.getInt64("statement_ts_us"));
            assertThat(value.getString("statement_time_zone")).isEqualTo("+09:00");
            // the statement had to wait, so it started long before the end
            final List<Long> now = microseconds(connection, "SELECT UNIX_TIMESTAMP(NOW(6))");
            assertThat(now.get(0) - stored.get(0)).isGreaterThan(1_000_000L);
        }
    }

    @Test
    void shouldMatchStoredSecondsWithoutFractionalSeconds() throws Exception {
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1)");
            startConnector();

            connection.execute("ALTER TABLE t ADD COLUMN c TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP");

            final long statementTime = consumeDdl("ALTER TABLE t ").getInt64("statement_ts_us");
            assertThat(microseconds(connection, "SELECT UNIX_TIMESTAMP(c) FROM t"))
                    .containsExactly(TimeUnit.MICROSECONDS.toSeconds(statementTime) * 1_000_000);
            if (!isMariaDb()) {
                // MariaDB can record microseconds that the statement does not use, MySQL does not
                assertThat(statementTime % 1_000_000).isZero();
            }
        }
    }

    @Test
    void shouldContainSystemTimeZoneAsRecorded() throws Exception {
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1)");
            startConnector();

            connection.execute("SET time_zone = 'SYSTEM'", "ALTER TABLE t ADD COLUMN c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");

            final Struct value = consumeDdl("ALTER TABLE t ");
            assertThat(value.getString("statement_time_zone")).isEqualTo("SYSTEM");
            // the stored value is in the time zone of the server, which the event does not contain
            assertThat(microseconds(connection, "SELECT UNIX_TIMESTAMP(c) FROM t")).containsExactly(value.getInt64("statement_ts_us"));
        }
    }

    @Test
    void shouldNotContainStatementContextInSnapshot() throws Exception {
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)");
        }
        startConnector();

        final Struct value = consumeDdl("CREATE TABLE `t`");
        assertThat(value.schema().field("statement_ts_us").schema().isOptional()).isTrue();
        assertThat(value.schema().field("statement_time_zone").schema().isOptional()).isTrue();
        assertThat(value.get("statement_ts_us")).isNull();
        assertThat(value.get("statement_time_zone")).isNull();
    }

    @Test
    void shouldContainStatementContextForRename() throws Exception {
        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)");
            startConnector();
            connection.execute("ALTER TABLE t RENAME TO t2");
        }
        final Struct value = consumeDdl("RENAME TO");
        assertThat(value.getInt64("statement_ts_us")).isNotNull();
        final Struct change = value.<Struct> getArray("tableChanges").get(0);
        assertThat(change.getString("id")).contains("t2");
        assertThat(change.getStruct("table").getArray("columns")).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)",
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c DATETIME(3) DEFAULT NOW(3)",
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c DATE DEFAULT (CURRENT_DATE)",
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c DATETIME(6) DEFAULT (NOW(6) + INTERVAL 7 DAY)",
            "id INT PRIMARY KEY, c TIME        | 1, '10:20:30'         | MODIFY COLUMN c DATETIME",
            "id INT PRIMARY KEY, c DATETIME    | 1, '2026-01-01 00:00' | MODIFY COLUMN c TIMESTAMP NULL",
            "id INT PRIMARY KEY, c TIMESTAMP   | 1, '2026-01-01 00:00' | MODIFY COLUMN c DATETIME",
            "id INT PRIMARY KEY                | 1                       | ADD COLUMN c TIMESTAMP DEFAULT '2026-01-01 00:00:00'"
    })
    void shouldAllowToReproduceExistingRows(String columns, String values, String alteration) throws Exception {
        try (BinlogTestConnection source = getTestDatabaseConnection(DATABASE.getDatabaseName());
                BinlogTestConnection sink = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            for (String table : List.of("source_t", "sink_t", "sink_without_context_t")) {
                source.execute("SET time_zone = '+00:00'", "CREATE TABLE " + table + " (" + columns + ")", "INSERT INTO " + table + " VALUES (" + values + ")");
            }
            startConnector();

            source.execute("SET time_zone = '+09:00'", "SET timestamp = " + STATEMENT_TIME, "ALTER TABLE source_t " + alteration);
            final Struct value = consumeDdl("ALTER TABLE source_t ");

            sink.execute("SET time_zone = '+00:00'", "ALTER TABLE sink_without_context_t " + alteration);
            // the server does not record the time zone if the result does not depend on it
            if (value.getString("statement_time_zone") != null) {
                sink.execute("SET time_zone = '" + value.getString("statement_time_zone") + "'");
            }
            sink.execute("SET timestamp = " + BigDecimal.valueOf(value.getInt64("statement_ts_us"), 6).toPlainString(),
                    value.getString("ddl").replace("source_t", "sink_t"),
                    "SET time_zone = '+00:00'");

            final String expected = value(sink, "source_t");
            assertThat(value(sink, "sink_t")).isEqualTo(expected);
            // the context makes a difference
            assertThat(value(sink, "sink_without_context_t")).isNotEqualTo(expected);
        }
    }

    private Struct consumeDdl(String fragment) throws InterruptedException {
        final List<String> others = new ArrayList<>();
        for (SourceRecord record = consumeRecord(); record != null; record = consumeRecord()) {
            if (record.topic().equals(DATABASE.getServerName())) {
                final Struct value = (Struct) record.value();
                if (value.getString("ddl") != null && value.getString("ddl").contains(fragment)) {
                    return value;
                }
                others.add(value.getString("ddl"));
            }
        }
        throw new AssertionError("No schema change event with '" + fragment + "', but " + others);
    }

    private static String value(BinlogTestConnection connection, String table) throws SQLException {
        return connection.queryAndMap("SELECT CAST(c AS CHAR) FROM " + table, connection.singleResultMapper(rs -> rs.getString(1), "one row expected"));
    }

    private static List<Long> microseconds(BinlogTestConnection connection, String query) throws SQLException {
        return connection.queryAndMap(query, rs -> {
            final List<Long> result = new ArrayList<>();
            while (rs.next()) {
                result.add(rs.getBigDecimal(1).movePointRight(6).longValueExact());
            }
            return result;
        });
    }
}
