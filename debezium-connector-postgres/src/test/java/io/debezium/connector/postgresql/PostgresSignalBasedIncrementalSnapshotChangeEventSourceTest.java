/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.DataCollection;
import io.debezium.relational.TableId;

/**
 * Unit tests for {@link PostgresSignalBasedIncrementalSnapshotChangeEventSource} table locking
 * and retry behavior without requiring mocks.
 */
public class PostgresSignalBasedIncrementalSnapshotChangeEventSourceTest {

    private static PostgresConnectorConfig config(boolean lockTable, long lockTimeoutMs, int maxRetries) {
        return new PostgresConnectorConfig(Configuration.create()
                .with(PostgresConnectorConfig.TOPIC_PREFIX, "test")
                .with(PostgresConnectorConfig.DATABASE_NAME, "postgres")
                .with(PostgresConnectorConfig.HOSTNAME, "localhost")
                .with(PostgresConnectorConfig.USER, "postgres")
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TABLE, lockTable)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_TIMEOUT_MS, lockTimeoutMs)
                .with(PostgresConnectorConfig.INCREMENTAL_SNAPSHOT_LOCK_MAX_RETRIES, maxRetries)
                .build());
    }

    private static final class RecordingPostgresConnection extends PostgresConnection {
        private final List<String> executedStatements = new ArrayList<>();
        private final AtomicInteger lockAttempts = new AtomicInteger();
        private final AtomicInteger rollbacks = new AtomicInteger();
        private final int failCount;
        private final String failSqlState;
        private final boolean autoCommit;

        RecordingPostgresConnection(int failCount, String failSqlState, boolean autoCommit) {
            super(JdbcConfiguration.create().build(), "test");
            this.failCount = failCount;
            this.failSqlState = failSqlState;
            this.autoCommit = autoCommit;
        }

        @Override
        public synchronized java.sql.Connection connection() {
            return (java.sql.Connection) java.lang.reflect.Proxy.newProxyInstance(
                    java.sql.Connection.class.getClassLoader(),
                    new Class<?>[]{ java.sql.Connection.class },
                    (proxy, method, args) -> {
                        if ("getAutoCommit".equals(method.getName())) {
                            return autoCommit;
                        }
                        if ("rollback".equals(method.getName())) {
                            rollbacks.incrementAndGet();
                            return null;
                        }
                        throw new UnsupportedOperationException("Unexpected call: " + method.getName());
                    });
        }

        @Override
        public JdbcConnection executeWithoutCommitting(String... sqlStatements) throws SQLException {
            for (String sql : sqlStatements) {
                executedStatements.add(sql);
                if (sql.startsWith("LOCK TABLE") && lockAttempts.getAndIncrement() < failCount) {
                    throw new SQLException("simulated failure", failSqlState);
                }
            }
            return this;
        }

        @Override
        public JdbcConnection rollback() {
            rollbacks.incrementAndGet();
            return this;
        }
    }

    @Test
    @FixFor("debezium/dbz#2804")
    void doesNothingWhenLockingDisabled() throws SQLException {
        final var conn = new RecordingPostgresConnection(0, null, false);
        final var source = new PostgresSignalBasedIncrementalSnapshotChangeEventSource(
                config(false, 500, 3), conn, null, null, null, null, null, null);

        source.beforeInsertOpenWindow(new DataCollection<>(new TableId(null, "s1", "customers")));

        assertThat(conn.executedStatements).isEmpty();
        assertThat(conn.rollbacks).hasValue(0);
    }

    @Test
    @FixFor("debezium/dbz#2804")
    void retriesDeadlockAndAcquiresShareLock() throws SQLException {
        final var conn = new RecordingPostgresConnection(1, "40P01", false);
        final var source = new PostgresSignalBasedIncrementalSnapshotChangeEventSource(
                config(true, 500, 2), conn, null, null, null, null, null, null);

        source.beforeInsertOpenWindow(new DataCollection<>(new TableId(null, "s1", "customers")));

        assertThat(conn.executedStatements).containsExactly(
                "SET LOCAL lock_timeout = 500",
                "LOCK TABLE \"s1\".\"customers\" IN SHARE MODE",
                "SET LOCAL lock_timeout = 500",
                "LOCK TABLE \"s1\".\"customers\" IN SHARE MODE");
        assertThat(conn.rollbacks).hasValue(1);
    }

    @Test
    @FixFor("debezium/dbz#2804")
    void rejectsAutoCommitWithoutExecutingLock() {
        final var conn = new RecordingPostgresConnection(0, null, true);
        final var source = new PostgresSignalBasedIncrementalSnapshotChangeEventSource(
                config(true, 500, 2), conn, null, null, null, null, null, null);

        assertThatThrownBy(() -> source.beforeInsertOpenWindow(new DataCollection<>(new TableId(null, "s1", "customers"))))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("auto-commit");
        assertThat(conn.executedStatements).isEmpty();
        assertThat(source.isRetriableWindowOpenFailure(new SQLException("auto-commit", "25000"))).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2804")
    void classifiesPrivilegeAndLockFailuresAsNonRetriableByOuterLoopWhenLockingEnabled() {
        final var conn = new RecordingPostgresConnection(0, null, false);
        final var enabled = new PostgresSignalBasedIncrementalSnapshotChangeEventSource(
                config(true, 500, 2), conn, null, null, null, null, null, null);
        final var disabled = new PostgresSignalBasedIncrementalSnapshotChangeEventSource(
                config(false, 500, 2), conn, null, null, null, null, null, null);

        assertThat(enabled.isRetriableWindowOpenFailure(new SQLException("denied", "42501"))).isFalse();
        assertThat(enabled.isRetriableWindowOpenFailure(new SQLException("timeout", "55P03"))).isFalse();
        assertThat(enabled.isRetriableWindowOpenFailure(new SQLException("deadlock", "40P01"))).isFalse();
        assertThat(enabled.isRetriableWindowOpenFailure(new SQLException("connection lost", "08006"))).isTrue();
        assertThat(disabled.isRetriableWindowOpenFailure(new SQLException("denied", "42501"))).isTrue();
    }
}
