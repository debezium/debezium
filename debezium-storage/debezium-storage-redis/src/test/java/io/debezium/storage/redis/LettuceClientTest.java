/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.storage.redis.offset.RedisOffsetBackingStoreConfig;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandType;

/**
 * Unit tests for the parts of the Lettuce client that need no running Redis.
 */
class LettuceClientTest {

    private static final String PROP_PREFIX = "offset.storage.redis.";

    @Test
    @DisplayName("a stalled pipeline fails within one response timeout, not one timeout per command")
    public void stalledPipelineShouldFailWithinASingleResponseTimeout() {
        // Only the first of 500 responses ever arrives. A budget scaled by the batch size would keep the
        // caller waiting for 500 x 200 ms = 100 s before reconnecting.
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(500);
        futures.get(0).complete("1-0");

        final long started = System.nanoTime();
        final RedisCommandTimeoutException thrown = assertThrows(RedisCommandTimeoutException.class,
                () -> LettuceClient.awaitInOrder(futures, 200));
        final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

        assertTrue(elapsedMs < 5_000, "expected the stall to be detected after about 200 ms but it took " + elapsedMs + " ms");
        assertTrue(thrown.getMessage().contains("command 2 of 500"), "the error should name the stalled command, but was: " + thrown.getMessage());
    }

    @Test
    @DisplayName("a pipeline that keeps making progress is not cut short by the response timeout")
    public void progressingPipelineShouldOutlastASingleResponseTimeout() throws Exception {
        // Every response arrives 150 ms after the previous one, so the whole batch takes about three times
        // longer than the 300 ms response timeout without ever stalling for that long.
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(6);
        final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            for (int i = 0; i < futures.size(); i++) {
                final AsyncCommand<String, String, String> future = futures.get(i);
                final String id = (i + 1) + "-0";
                executor.schedule(() -> future.complete(id), 150L * (i + 1), TimeUnit.MILLISECONDS);
            }

            assertEquals(List.of("1-0", "2-0", "3-0", "4-0", "5-0", "6-0"), LettuceClient.awaitInOrder(futures, 300));
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("a lost connection surfaces unwrapped, so the caller reconnects instead of treating it as a server error")
    public void lostConnectionShouldSurfaceUnwrapped() {
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(2);
        futures.get(0).complete("1-0");
        futures.get(1).completeExceptionally(new RedisConnectionException("Connection closed"));

        final RedisConnectionException thrown = assertThrows(RedisConnectionException.class,
                () -> LettuceClient.awaitInOrder(futures, 1_000));

        assertEquals("Connection closed", thrown.getMessage());
    }

    @Test
    @DisplayName("a cancelled pipelined command is reported as a driver failure, not an unmapped CancellationException")
    public void cancelledPipelinedCommandShouldSurfaceAsADriverFailure() {
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(2);
        futures.get(0).complete("1-0");
        futures.get(1).cancel(true);

        final RedisException thrown = assertThrows(RedisException.class, () -> LettuceClient.awaitInOrder(futures, 1_000));

        assertTrue(thrown.getMessage().contains("command 2 of 2"), "the error should name the cancelled command, but was: " + thrown.getMessage());
    }

    @Test
    @DisplayName("a server error keeps its place in the batch, so the caller retries only what was refused")
    public void serverErrorsShouldKeepTheirPlaceInTheBatch() throws Exception {
        final String oom = "OOM command not allowed when used memory > 'maxmemory'.";
        final String wrongType = "WRONGTYPE Operation against a key holding the wrong kind of value";
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(4);
        futures.get(0).complete("1-0");
        futures.get(1).completeExceptionally(new RedisCommandExecutionException(oom));
        futures.get(2).completeExceptionally(new RedisCommandExecutionException(wrongType));
        futures.get(3).complete("4-0");

        assertEquals(List.of("1-0", oom, wrongType, "4-0"), LettuceClient.awaitInOrder(futures, 1_000));
    }

    @Test
    @DisplayName("a response timeout of zero waits without a bound, as a Jedis socket timeout of zero does")
    public void zeroResponseTimeoutShouldWaitWithoutABound() throws Exception {
        final List<AsyncCommand<String, String, String>> futures = pendingXadds(1);
        final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            executor.schedule(() -> futures.get(0).complete("1-0"), 200, TimeUnit.MILLISECONDS);

            assertEquals(List.of("1-0"), LettuceClient.awaitInOrder(futures, 0));
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("different trust store and key store types are rejected, since Lettuce applies one type to both")
    public void shouldRejectDifferentStoreTypes() {
        final Map<String, String> props = new HashMap<>();
        // Deliberately unreachable and nonexistent: the rejection must happen before the stores are read.
        props.put(PROP_PREFIX + "address", "127.0.0.1:1");
        props.put(PROP_PREFIX + "client.library", RedisClientLibrary.LETTUCE.getValue());
        props.put(PROP_PREFIX + "ssl.enabled", "true");
        props.put(PROP_PREFIX + "ssl.truststore.path", "/nonexistent/truststore.p12");
        props.put(PROP_PREFIX + "ssl.truststore.type", "PKCS12");
        props.put(PROP_PREFIX + "ssl.keystore.path", "/nonexistent/keystore.jks");
        props.put(PROP_PREFIX + "ssl.keystore.type", "JKS");
        final RedisOffsetBackingStoreConfig config = new RedisOffsetBackingStoreConfig(Configuration.from(props));

        final DebeziumException thrown = assertThrows(DebeziumException.class,
                () -> RedisConnection.getInstance(config).getRedisClient(RedisConnection.DEBEZIUM_OFFSETS_CLIENT_NAME, false, 0, false, 0));

        assertTrue(thrown.getMessage().contains("'PKCS12'") && thrown.getMessage().contains("'JKS'"),
                "the error should name both store types, but was: " + thrown.getMessage());
    }

    /**
     * Real, unsent Lettuce commands: they stay pending until a test completes them, just as they would while
     * waiting for Redis to answer.
     */
    private static List<AsyncCommand<String, String, String>> pendingXadds(int count) {
        final List<AsyncCommand<String, String, String>> futures = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            futures.add(new AsyncCommand<>(new Command<>(CommandType.XADD, new StatusOutput<>(StringCodec.UTF8))));
        }
        return futures;
    }

    @Test
    @DisplayName("cluster mode is rejected before any connection attempt")
    public void shouldRejectClusterModeUpFront() {
        Map<String, String> props = new HashMap<>();
        // Deliberately unreachable: the rejection must happen before the client tries to connect.
        props.put(PROP_PREFIX + "address", "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3");
        props.put(PROP_PREFIX + "cluster.enabled", "true");
        props.put(PROP_PREFIX + "client.library", RedisClientLibrary.LETTUCE.getValue());
        RedisOffsetBackingStoreConfig config = new RedisOffsetBackingStoreConfig(Configuration.from(props));

        DebeziumException thrown = assertThrows(DebeziumException.class,
                () -> RedisConnection.getInstance(config)
                        .getRedisClient(RedisConnection.DEBEZIUM_OFFSETS_CLIENT_NAME, false, 0, false, 0));

        assertTrue(thrown.getMessage().contains("Cluster"),
                "the error should name cluster mode as the unsupported feature, but was: " + thrown.getMessage());
    }

    @Test
    @DisplayName("a missing Lettuce driver is reported with an actionable message, not a NoClassDefFoundError")
    public void shouldRejectAMissingLettuceDriver() {
        // The distribution archive no longer bundles lettuce-core, so this is the message a user sees when
        // they flip redis.client.library=lettuce without adding the driver themselves.
        DebeziumException thrown = assertThrows(DebeziumException.class,
                () -> RedisConnection.requireLettuceDriver(new DriverHidingClassLoader()));

        assertTrue(thrown.getMessage().contains("io.lettuce:lettuce-core"),
                "expected the artifact coordinates in the message but got: " + thrown.getMessage());
        assertTrue(thrown.getMessage().contains("redis.client.library=jedis"),
                "expected the fallback to be suggested but got: " + thrown.getMessage());
    }

    @Test
    @DisplayName("the driver check passes when lettuce-core is on the classpath")
    public void shouldAcceptAPresentLettuceDriver() {
        RedisConnection.requireLettuceDriver(getClass().getClassLoader());
    }

    /**
     * Stands in for a deployment that selected the Lettuce client without putting the driver on the
     * classpath. Everything else resolves normally so that only the driver lookup is exercised.
     */
    private static final class DriverHidingClassLoader extends ClassLoader {

        private DriverHidingClassLoader() {
            super(LettuceClientTest.class.getClassLoader());
        }

        @Override
        public Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("io.lettuce.")) {
                throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
        }
    }
}
