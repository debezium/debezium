/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;

/**
 * Verifies how {@link RedisConnection} picks the client from the client modules found on the classpath.
 */
public class RedisClientFactorySelectionTest {

    private static final RedisClientFactory JEDIS = new LibraryOnlyFactory(RedisClientLibrary.JEDIS);
    private static final RedisClientFactory LETTUCE = new LibraryOnlyFactory(RedisClientLibrary.LETTUCE);

    @Test
    @DisplayName("the only client module on the classpath is used when no library is configured")
    public void shouldUseTheOnlyAvailableClient() {
        assertSame(JEDIS, RedisConnection.selectClientFactory(List.of(JEDIS), null));
        assertSame(LETTUCE, RedisConnection.selectClientFactory(List.of(LETTUCE), null));
    }

    @Test
    @DisplayName("Jedis is used when both client modules are on the classpath and no library is configured")
    public void shouldDefaultToJedisWhenBothClientsAreAvailable() {
        assertSame(JEDIS, RedisConnection.selectClientFactory(List.of(LETTUCE, JEDIS), null));
    }

    @Test
    @DisplayName("the configured library wins when both client modules are on the classpath")
    public void shouldUseTheConfiguredLibrary() {
        assertSame(LETTUCE, RedisConnection.selectClientFactory(List.of(JEDIS, LETTUCE), RedisClientLibrary.LETTUCE));
        assertSame(JEDIS, RedisConnection.selectClientFactory(List.of(JEDIS, LETTUCE), RedisClientLibrary.JEDIS));
    }

    @Test
    @DisplayName("a configured library whose module is missing is reported with the module name")
    public void shouldRejectAConfiguredLibraryThatIsMissing() {
        final DebeziumException thrown = assertThrows(DebeziumException.class,
                () -> RedisConnection.selectClientFactory(List.of(JEDIS), RedisClientLibrary.LETTUCE));

        assertTrue(thrown.getMessage().contains("debezium-storage-redis-lettuce"),
                "the error should name the missing module, but was: " + thrown.getMessage());
    }

    @Test
    @DisplayName("a classpath without any client module is reported with the modules to add")
    public void shouldRejectAMissingClientModule() {
        final DebeziumException thrown = assertThrows(DebeziumException.class,
                () -> RedisConnection.selectClientFactory(List.of(), null));

        assertTrue(thrown.getMessage().contains("debezium-storage-redis-jedis")
                && thrown.getMessage().contains("debezium-storage-redis-lettuce"),
                "the error should name both client modules, but was: " + thrown.getMessage());
    }

    /**
     * A factory that only reports its library, since selection never creates a client.
     */
    private static final class LibraryOnlyFactory implements RedisClientFactory {

        private final RedisClientLibrary library;

        private LibraryOnlyFactory(RedisClientLibrary library) {
            this.library = library;
        }

        @Override
        public RedisClientLibrary library() {
            return library;
        }

        @Override
        public RedisClient create(RedisConnection connection, String clientName) {
            throw new UnsupportedOperationException("Selection must not create a client");
        }
    }
}
