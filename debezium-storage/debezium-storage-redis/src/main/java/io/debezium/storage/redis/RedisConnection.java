/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;

/**
 * Establishes a new connection to Redis
 *
 * @author Yossi Shirizli
 */
public class RedisConnection {
    private static final Logger LOGGER = LoggerFactory.getLogger(RedisConnection.class);

    public static final String DEBEZIUM_OFFSETS_CLIENT_NAME = "debezium:offsets";
    public static final String DEBEZIUM_SCHEMA_HISTORY = "debezium:schema_history";
    private static final String HOST_PORT_ERROR = "Invalid host:port format in '<...>.redis.address' property.";
    private static final String LETTUCE_DRIVER_CLASS = "io.lettuce.core.RedisClient";
    private static final String LETTUCE_DRIVER_ARTIFACT = "io.lettuce:lettuce-core";

    // Package private so that the driver-specific client factories in this package can read the
    // connection settings without this class having to reference their (possibly absent) driver types.
    final String address;
    final int dbIndex;
    final String user;
    final String password;
    final int connectionTimeout;
    final int socketTimeout;
    final boolean sslEnabled;
    final boolean hostnameVerificationEnabled;
    final boolean clusterEnabled;
    final RedisClientLibrary clientLibrary;
    final String truststorePath;
    final String truststorePassword;
    final String truststoreType;
    final String keystorePath;
    final String keystorePassword;
    final String keystoreType;

    /**
     *
     * @param address
     * @param user
     * @param password
     * @param connectionTimeout
     * @param socketTimeout
     * @param sslEnabled
     */
    public RedisConnection(String address, int dbIndex, String user, String password, int connectionTimeout, int socketTimeout, boolean sslEnabled) {
        this(address, dbIndex, user, password, connectionTimeout, socketTimeout, sslEnabled, false);
    }

    /**
     *
     * @param address
     * @param user
     * @param password
     * @param connectionTimeout
     * @param socketTimeout
     * @param sslEnabled
     * @param hostnameVerificationEnabled
     */
    public RedisConnection(String address, int dbIndex, String user, String password, int connectionTimeout, int socketTimeout, boolean sslEnabled,
                           boolean hostnameVerificationEnabled) {
        this(address, dbIndex, user, password, connectionTimeout, socketTimeout, sslEnabled, hostnameVerificationEnabled,
                null, null, null, null, null, null);
    }

    /**
     *
     * @param address
     * @param user
     * @param password
     * @param connectionTimeout
     * @param socketTimeout
     * @param sslEnabled
     * @param hostnameVerificationEnabled
     * @param truststorePath
     * @param truststorePassword
     * @param truststoreType
     * @param keystorePath
     * @param keystorePassword
     * @param keystoreType
     */
    public RedisConnection(String address, int dbIndex, String user, String password, int connectionTimeout, int socketTimeout, boolean sslEnabled,
                           boolean hostnameVerificationEnabled, String truststorePath, String truststorePassword, String truststoreType,
                           String keystorePath, String keystorePassword, String keystoreType) {
        this(address, dbIndex, user, password, connectionTimeout, socketTimeout, sslEnabled, hostnameVerificationEnabled,
                truststorePath, truststorePassword, truststoreType, keystorePath, keystorePassword, keystoreType, false);
    }

    public RedisConnection(String address, int dbIndex, String user, String password, int connectionTimeout, int socketTimeout, boolean sslEnabled,
                           boolean hostnameVerificationEnabled, String truststorePath, String truststorePassword, String truststoreType,
                           String keystorePath, String keystorePassword, String keystoreType, boolean clusterEnabled) {
        this(address, dbIndex, user, password, connectionTimeout, socketTimeout, sslEnabled, hostnameVerificationEnabled,
                truststorePath, truststorePassword, truststoreType, keystorePath, keystorePassword, keystoreType, clusterEnabled,
                RedisClientLibrary.JEDIS);
    }

    public RedisConnection(String address, int dbIndex, String user, String password, int connectionTimeout, int socketTimeout, boolean sslEnabled,
                           boolean hostnameVerificationEnabled, String truststorePath, String truststorePassword, String truststoreType,
                           String keystorePath, String keystorePassword, String keystoreType, boolean clusterEnabled, RedisClientLibrary clientLibrary) {
        validateHostPort(address);

        this.address = address;
        this.dbIndex = dbIndex;
        this.user = user;
        this.password = password;
        this.connectionTimeout = connectionTimeout;
        this.socketTimeout = socketTimeout;
        this.sslEnabled = sslEnabled;
        this.hostnameVerificationEnabled = hostnameVerificationEnabled;
        this.clusterEnabled = clusterEnabled;
        this.clientLibrary = clientLibrary;
        this.truststorePath = truststorePath;
        this.truststorePassword = truststorePassword;
        this.truststoreType = truststoreType;
        this.keystorePath = keystorePath;
        this.keystorePassword = keystorePassword;
        this.keystoreType = keystoreType;
    }

    /**
     * Creates a new RedisConnection instance from the provided RedisCommonConfig.
     *
     * @param config the RedisCommonConfig containing connection parameters
     * @return a new RedisConnection instance
     */
    public static RedisConnection getInstance(RedisCommonConfig config) {
        return new RedisConnection(
                config.getAddress(),
                config.getDbIndex(),
                config.getUser(),
                config.getPassword(),
                config.getConnectionTimeout(),
                config.getSocketTimeout(),
                config.isSslEnabled(),
                config.isHostnameVerificationEnabled(),
                config.getTruststorePath(),
                config.getTruststorePassword(),
                config.getTruststoreType(),
                config.getKeystorePath(),
                config.getKeystorePassword(),
                config.getKeystoreType(),
                config.isClusterEnabled(),
                config.getClientLibrary());
    }

    /**
     *
     * @param clientName
     * @param waitEnabled
     * @param waitTimeout
     * @param waitRetry
     * @param waitRetryDelay
     * @return
     * @throws RedisClientConnectionException
     */
    public RedisClient getRedisClient(String clientName, boolean waitEnabled, long waitTimeout, boolean waitRetry, long waitRetryDelay) {
        if (waitEnabled && waitTimeout <= 0) {
            throw new DebeziumException("Redis client wait timeout should be positive");
        }

        // Use config-driven driver selection; when 'lettuce' is requested, a Lettuce-backed client is created.
        if (RedisClientLibrary.LETTUCE == this.clientLibrary) {
            return createLettuceClient(clientName, waitEnabled, waitTimeout, waitRetry, waitRetryDelay);
        }
        return createJedisClient(clientName, waitEnabled, waitTimeout, waitRetry, waitRetryDelay);
    }

    /**
     * Creates a Lettuce-backed client. {@code lettuce-core} is a provided dependency of this module, so
     * every Lettuce type stays inside {@link LettuceClient}; this method must not reference any of them
     * directly, otherwise loading this class would fail when the driver is absent.
     */
    private RedisClient createLettuceClient(String clientName, boolean waitEnabled, long waitTimeout, boolean waitRetry, long waitRetryDelay) {
        if (this.clusterEnabled) {
            throw new DebeziumException(
                    "The Lettuce client does not yet support Redis Cluster mode; use the Jedis client (redis.client.library=jedis) for cluster mode.");
        }

        requireLettuceDriver(getClass().getClassLoader());

        final var lettuce = LettuceClient.create(this, clientName);
        // Use WAIT wrapper only for standalone
        final RedisClient redisClient = waitEnabled ? new WaitReplicasRedisClient(lettuce, 1, waitTimeout, waitRetry, waitRetryDelay) : lettuce;
        LOGGER.info("Using Redis client '{}'", redisClient);
        return redisClient;
    }

    /**
     * Fails fast with an actionable message when the Lettuce driver was requested but is not on the
     * classpath, instead of letting a {@link NoClassDefFoundError} escape from deep inside
     * {@link LettuceClient}. The distribution archive deliberately does not bundle the driver.
     *
     * <p>Package private, and taking the class loader as an argument, so that a test can supply one that
     * hides the driver.
     */
    static void requireLettuceDriver(ClassLoader classLoader) {
        try {
            Class.forName(LETTUCE_DRIVER_CLASS, false, classLoader);
        }
        catch (ClassNotFoundException e) {
            throw new DebeziumException("redis.client.library=lettuce requires '" + LETTUCE_DRIVER_ARTIFACT
                    + "' on the runtime classpath, which the Debezium distribution does not bundle. Add it together with its "
                    + "Netty and Reactor dependencies, or set redis.client.library=jedis.", e);
        }
    }

    /**
     * Creates a Jedis-backed client. Every Jedis type stays inside {@link JedisClientFactory}, {@link JedisClient}
     * and {@link JedisClusterClient}; this method must not reference any of them directly, so that a deployment
     * that uses only the Lettuce client can leave Jedis off the classpath.
     */
    private RedisClient createJedisClient(String clientName, boolean waitEnabled, long waitTimeout, boolean waitRetry, long waitRetryDelay) {
        final var jedis = JedisClientFactory.create(this, clientName);
        // Use WAIT wrapper only for standalone
        final RedisClient redisClient = waitEnabled && !this.clusterEnabled ? new WaitReplicasRedisClient(jedis, 1, waitTimeout, waitRetry, waitRetryDelay) : jedis;
        LOGGER.info("Using Redis client '{}'", redisClient);
        return redisClient;
    }

    private void validateHostPort(String address) {
        Pattern pattern = Pattern.compile("^[\\w.-]+:\\d{1,5}+$");
        // Support comma-separated list of host:port pairs for cluster mode
        String[] parts = address.split(",");
        for (String part : parts) {
            String trimmed = part.trim();
            if (trimmed.isEmpty() || !pattern.matcher(trimmed).matches()) {
                throw new DebeziumException(HOST_PORT_ERROR);
            }
        }
    }
}
