/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import io.debezium.config.Configuration;
import io.debezium.storage.redis.offset.RedisOffsetBackingStoreConfig;
import io.debezium.testing.testcontainers.ImageNames;

/**
 * Integration tests of a {@link RedisClient} against a single (standalone) Redis instance. Each client module
 * runs them against its own client by extending this class, so the suite doubles as the behavioural parity
 * check between the libraries. The tests leave {@code redis.client.library} unset, so they also cover picking
 * the client from the only client module on the classpath.
 */
@Testcontainers
public abstract class RedisClientIT {

    private static final String REDIS_CONTAINER_IMAGE = ImageNames.REDIS_ALPINE_IMAGE;
    private static final String PROP_PREFIX = "offset.storage.redis.";
    private static final String CLIENT_NAME = RedisConnection.DEBEZIUM_OFFSETS_CLIENT_NAME;
    private static final String OOM_MESSAGE = "OOM command not allowed when used memory > 'maxmemory'";

    @Container
    public GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse(REDIS_CONTAINER_IMAGE))
            .withExposedPorts(6379);

    private RedisClient client;

    /**
     * @return the type of client the module under test is expected to create
     */
    protected abstract Class<? extends RedisClient> clientType();

    @BeforeEach
    public void setUp() {
        redis.start();
        Map<String, String> props = new HashMap<>();
        props.put(PROP_PREFIX + "address", redis.getHost() + ":" + redis.getFirstMappedPort());
        RedisOffsetBackingStoreConfig config = new RedisOffsetBackingStoreConfig(Configuration.from(props));
        client = RedisConnection.getInstance(config).getRedisClient(CLIENT_NAME, false, 0, false, 0);
    }

    @AfterEach
    public void tearDown() {
        if (client != null) {
            client.close();
            client = null;
        }
        if (redis != null) {
            redis.stop();
        }
    }

    @Test
    @DisplayName("the client of the only client module on the classpath is used when redis.client.library is not set")
    public void shouldCreateTheClientOfTheModuleOnTheClasspath() {
        assertTrue(clientType().isInstance(client), "Expected a " + clientType().getSimpleName() + " instance but got " + client);
    }

    @Test
    @DisplayName("xadd/xrange/xlen round-trip on a stream")
    public void shouldWriteAndReadStream() {
        String key = "test:stream";
        Map<String, String> entry = new HashMap<>();
        entry.put("field", "value");

        String id = client.xadd(key, entry);
        assertNotNull(id, "XADD should return a stream entry id");
        assertEquals(1L, client.xlen(key));

        List<Map<String, String>> range = client.xrange(key);
        assertEquals(1, range.size());
        assertEquals("value", range.get(0).get("field"));
    }

    @Test
    @DisplayName("pipelined xadd writes all entries")
    public void shouldWritePipelinedStream() {
        String key = "test:stream:pipeline";
        List<SimpleEntry<String, Map<String, String>>> hashes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            hashes.add(new SimpleEntry<>(key, Map.of("i", String.valueOf(i))));
        }

        List<String> ids = client.xadd(hashes);
        assertEquals(3, ids.size());
        assertEquals(3L, client.xlen(key));
    }

    @Test
    @DisplayName("hset/hgetAll round-trip on a hash")
    public void shouldWriteAndReadHash() {
        String key = "test:hash";
        client.hset(key.getBytes(), "field".getBytes(), "value".getBytes());

        Map<String, String> hash = client.hgetAll(key);
        assertEquals("value", hash.get("field"));
    }

    @Test
    @DisplayName("hset reports 1 for a new field and 0 for an update")
    public void shouldReportWhetherTheFieldWasCreated() {
        // RedisOffsetBackingStore.save() returns this value straight to Kafka Connect, and Lettuce natively
        // answers with a Boolean, so the mapping to the Jedis-shaped count is worth pinning down.
        String key = "test:hash:created";
        assertEquals(1L, client.hset(key.getBytes(), "field".getBytes(), "value".getBytes()));
        assertEquals(0L, client.hset(key.getBytes(), "field".getBytes(), "other".getBytes()));

        assertEquals("other", client.hgetAll(key).get("field"));
    }

    @Test
    @DisplayName("hset round-trips non-ASCII payloads through the string codec")
    public void shouldRoundTripNonAsciiHashValues() {
        String key = "test:hash:utf8";
        String value = "\uc624\ud504\uc14b-\u30c6\u30b9\u30c8-\u00e9\u00e0";
        client.hset(key.getBytes(StandardCharsets.UTF_8), "field".getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8));

        assertEquals(value, client.hgetAll(key).get("field"));
    }

    @Test
    @DisplayName("hset stores its arguments byte for byte, even when they are not valid UTF-8")
    public void shouldStoreHashArgumentsUnchanged() throws Exception {
        // Decoding these as UTF-8 would turn both fields into U+FFFD, so they would collapse into one field
        // and the original bytes could not be recovered, not even by switching to another client.
        final byte[] key = "test:hash:binary".getBytes(StandardCharsets.UTF_8);
        final byte[] firstField = { (byte) 0xC3, (byte) 0x28 };
        final byte[] secondField = { (byte) 0xFF };
        final byte[] value = { (byte) 0x80, 0x00, (byte) 0xFE };

        assertEquals(1L, client.hset(key, firstField, value));
        assertEquals(1L, client.hset(key, secondField, value));

        // Read back through redis-cli, since hgetAll decodes to String for every client. Without --raw,
        // redis-cli escapes every byte outside printable ASCII, so the stored bytes can be compared exactly.
        final String stored = redis.execInContainer("redis-cli", "--no-raw", "hgetall", "test:hash:binary").getStdout();
        assertEquals(List.of("\\xc3(", "\\x80\\x00\\xfe", "\\xff", "\\x80\\x00\\xfe"), quotedValues(stored),
                "both fields and their values should be stored byte for byte, but HGETALL returned:\n" + stored);
    }

    @Test
    @DisplayName("writes refused at maxmemory keep their place in a pipelined batch instead of failing it")
    public void outOfMemoryResponsesShouldKeepTheirPlaceInABatch() throws Exception {
        // The Debezium Server Redis sink commits the entries whose response is an ID and retries only those
        // answered with the OOM error, so every response must stay at the position of its entry.
        final String key = "test:stream:oom";
        final Map<String, String> entry = Map.of("payload", "x".repeat(200 * 1024));
        final List<SimpleEntry<String, Map<String, String>>> batch = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            batch.add(new SimpleEntry<>(key, entry));
        }

        // Room for a few entries only: the first writes of the batch succeed, the later ones are refused.
        final long usedMemory = Long.parseLong(client.info("memory").lines()
                .filter(line -> line.startsWith("used_memory:"))
                .findFirst().orElseThrow().substring("used_memory:".length()).trim());
        redis.execInContainer("redis-cli", "config", "set", "maxmemory-policy", "noeviction");
        redis.execInContainer("redis-cli", "config", "set", "maxmemory", String.valueOf(usedMemory + 1024 * 1024));

        final List<String> responses = client.xadd(batch);

        assertEquals(batch.size(), responses.size(), "expected one response per entry but got " + responses);
        final long written = responses.stream().filter(response -> response.matches("\\d+-\\d+")).count();
        final long refused = responses.stream().filter(response -> response.contains(OOM_MESSAGE)).count();
        assertEquals(batch.size(), written + refused, "every response should be an ID or the OOM error: " + responses);
        assertTrue(written > 0 && refused > 0, "expected a batch mixing written and refused entries: " + responses);
        assertTrue(responses.get(0).matches("\\d+-\\d+"), "the first entry fits and should be written: " + responses.get(0));
        assertTrue(responses.get(batch.size() - 1).contains(OOM_MESSAGE), "the last entry should be refused");
        assertEquals(written, client.xlen(key), "the IDs should account for exactly the entries in the stream");
    }

    @Test
    @DisplayName("any server error keeps its place in a pipelined batch, so the entries written around it are not written again")
    public void serverErrorsShouldKeepTheirPlaceInABatch() {
        final String stream = "test:stream:mixed";
        final String hash = "test:hash:not-a-stream";
        client.hset(hash.getBytes(StandardCharsets.UTF_8), "field".getBytes(StandardCharsets.UTF_8), "value".getBytes(StandardCharsets.UTF_8));
        final List<SimpleEntry<String, Map<String, String>>> batch = List.of(
                new SimpleEntry<>(stream, Map.of("n", "1")),
                new SimpleEntry<>(hash, Map.of("n", "2")),
                new SimpleEntry<>(stream, Map.of("n", "3")));

        final List<String> responses = client.xadd(batch);

        assertEquals(3, responses.size(), "expected one response per entry but got " + responses);
        assertTrue(responses.get(0).matches("\\d+-\\d+"), "the first entry should be written: " + responses.get(0));
        assertTrue(responses.get(1).contains("WRONGTYPE"), "the second entry should carry the server error: " + responses.get(1));
        assertTrue(responses.get(2).matches("\\d+-\\d+"), "the entry after the error should be written: " + responses.get(2));
        assertEquals(2L, client.xlen(stream));
    }

    @Test
    @DisplayName("a rejected password is reported as such, not as a connection failure that would be retried")
    public void rejectedPasswordShouldNotBeReportedAsAConnectionFailure() throws Exception {
        redis.execInContainer("redis-cli", "config", "set", "requirepass", "secret");

        final RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> newClient(Map.of(PROP_PREFIX + "password", "wrong")));

        assertFalse(thrown instanceof RedisClientConnectionException, "a rejected password must not trigger a reconnect: " + thrown);
        assertTrue(thrown.getMessage().contains("invalid password"), "the error should carry the server's reason, but was: " + thrown.getMessage());
    }

    @Test
    @DisplayName("a socket timeout of zero means no timeout for pipelined batches")
    public void zeroSocketTimeoutShouldNotFailPipelinedBatches() {
        final String key = "test:stream:no-timeout";
        final List<SimpleEntry<String, Map<String, String>>> batch = List.of(
                new SimpleEntry<>(key, Map.of("n", "1")),
                new SimpleEntry<>(key, Map.of("n", "2")));

        final RedisClient batchClient = newClient(Map.of(PROP_PREFIX + "socket.timeout.ms", "0"));
        try {
            final List<String> responses = batchClient.xadd(batch);

            assertTrue(responses.stream().allMatch(response -> response.matches("\\d+-\\d+")), "expected two entry IDs but got " + responses);
        }
        finally {
            batchClient.close();
        }
    }

    private RedisClient newClient(Map<String, String> overrides) {
        final Map<String, String> props = new HashMap<>();
        props.put(PROP_PREFIX + "address", redis.getHost() + ":" + redis.getFirstMappedPort());
        props.putAll(overrides);
        final RedisOffsetBackingStoreConfig config = new RedisOffsetBackingStoreConfig(Configuration.from(props));
        return RedisConnection.getInstance(config).getRedisClient(CLIENT_NAME, false, 0, false, 0);
    }

    /**
     * @return the quoted values of a {@code redis-cli --no-raw} reply, in order and still escaped
     */
    private static List<String> quotedValues(String reply) {
        final List<String> values = new ArrayList<>();
        reply.lines()
                .map(String::trim)
                .map(line -> line.replaceFirst("^\\d+\\)\\s*", ""))
                .filter(line -> line.length() >= 2 && line.startsWith("\"") && line.endsWith("\""))
                .forEach(line -> values.add(line.substring(1, line.length() - 1)));
        return values;
    }

    @Test
    @DisplayName("info and clientList are supported")
    public void shouldReturnServerMetadata() {
        assertNotNull(client.info("server"));
        assertTrue(client.clientList().contains(CLIENT_NAME), "CLIENT LIST should report the configured client name");
    }
}
