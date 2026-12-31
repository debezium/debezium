/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import io.debezium.jdbc.JdbcConfiguration;

/**
 * Unit tests for stopping replication slot polling in {@link PostgresConnection}.
 */
public class PostgresConnectionSlotRetryTest {

    private static PostgresConnection createStubConnection(AtomicInteger queryCount, QueryBehavior behavior) {
        final JdbcConfiguration config = JdbcConfiguration.create()
                .with(JdbcConfiguration.DATABASE, "test_db")
                .build();
        return new PostgresConnection(config, null, null, PostgresConnection.CONNECTION_GENERAL) {
            @Override
            protected ServerInfo.ReplicationSlot queryForSlot(String slotName, String database, String pluginName,
                                                              ResultSetMapper<ServerInfo.ReplicationSlot> map)
                    throws SQLException {
                queryCount.incrementAndGet();
                return behavior.get();
            }
        };
    }

    @FunctionalInterface
    private interface QueryBehavior {
        ServerInfo.ReplicationSlot get() throws SQLException;
    }

    @Test
    void shouldAbortImmediatelyWhenStopAlreadyRequested() {
        final AtomicInteger queryCount = new AtomicInteger();
        try (PostgresConnection connection = createStubConnection(queryCount, () -> null)) {
            assertThatThrownBy(() -> connection.getReplicationSlotState("slot", "pgoutput", () -> true))
                    .isInstanceOf(ConnectException.class)
                    .hasMessageContaining("Stop requested");
            assertThat(queryCount.get()).isZero();
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
        }
    }

    @Test
    void shouldAbortAfterAttemptWhenStopRequestedDuringRetry() {
        final AtomicInteger queryCount = new AtomicInteger();
        final AtomicBoolean stopRequested = new AtomicBoolean(false);
        try (PostgresConnection connection = createStubConnection(queryCount, () -> {
            stopRequested.set(true);
            return null;
        })) {
            final long startNanos = System.nanoTime();
            assertThatThrownBy(() -> connection.getReplicationSlotState("slot", "pgoutput", stopRequested::get))
                    .isInstanceOf(ConnectException.class)
                    .hasMessageContaining("Stop requested");
            final Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            assertThat(queryCount.get()).isEqualTo(1);
            assertThat(elapsed).isLessThan(Duration.ofSeconds(1));
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
        }
    }

    @Test
    void shouldReturnSlotStateWhenSlotReturnedBeforeStop() throws SQLException {
        final AtomicInteger queryCount = new AtomicInteger();
        try (PostgresConnection connection = createStubConnection(queryCount, () -> ServerInfo.ReplicationSlot.INVALID)) {
            assertThat(connection.getReplicationSlotState("slot", "pgoutput", () -> false)).isNull();
            assertThat(queryCount.get()).isEqualTo(1);
        }
    }
}
