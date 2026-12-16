/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis.jedis;

import java.io.File;
import java.util.HashSet;
import java.util.Set;

import javax.net.ssl.SSLParameters;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.storage.redis.RedisClient;
import io.debezium.storage.redis.RedisClientConnectionException;
import io.debezium.storage.redis.RedisClientFactory;
import io.debezium.storage.redis.RedisClientLibrary;
import io.debezium.storage.redis.RedisConnection;
import io.debezium.util.Strings;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.SslOptions;
import redis.clients.jedis.SslVerifyMode;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * Creates the Jedis-backed clients. Registered through {@link java.util.ServiceLoader}, so that
 * {@link RedisConnection} finds it whenever this module is on the classpath.
 */
public class JedisClientFactory implements RedisClientFactory {

    private static final Logger LOGGER = LoggerFactory.getLogger(JedisClientFactory.class);

    @Override
    public RedisClientLibrary library() {
        return RedisClientLibrary.JEDIS;
    }

    /**
     * Creates and connects a Jedis client: a {@link JedisClusterClient} when cluster mode is enabled, a
     * {@link JedisClient} otherwise.
     *
     * @param conn the connection settings
     * @param clientName the name to report through {@code CLIENT SETNAME}; not applied in cluster mode
     * @return a connected client, not wrapped for {@code WAIT}
     * @throws RedisClientConnectionException if the connection could not be established
     */
    @Override
    public RedisClient create(RedisConnection conn, String clientName) {
        try {
            final DefaultJedisClientConfig.Builder configBuilder = DefaultJedisClientConfig.builder()
                    .database(conn.getDbIndex())
                    .connectionTimeoutMillis(conn.getConnectionTimeout())
                    .socketTimeoutMillis(conn.getSocketTimeout())
                    .ssl(conn.isSslEnabled());

            final boolean configureSslOptions = conn.isSslEnabled() && (!Strings.isNullOrEmpty(conn.getTruststorePath()) ||
                    !Strings.isNullOrEmpty(conn.getKeystorePath()));

            // The SslOptions in Jedis override the default SSL context if explicitly configured.
            // - When a custom truststore or keystore is provided for the Jedis client, hostname verification
            // must also be configured explicitly through the SslOptions.
            // - If no custom truststore or keystore is provided, hostname verification will rely on the
            // SSLParameters, which use the truststore or keystore specified via system properties.
            if (configureSslOptions) {
                final var tsPasswordRaw = !Strings.isNullOrEmpty(conn.getTruststorePassword()) ? conn.getTruststorePassword().toCharArray() : null;
                final var ksPasswordRaw = !Strings.isNullOrEmpty(conn.getKeystorePassword()) ? conn.getKeystorePassword().toCharArray() : null;
                final var sslOptions = SslOptions.builder()
                        .truststore(new File(conn.getTruststorePath()), tsPasswordRaw)
                        .trustStoreType(conn.getTruststoreType())
                        .keystore(new File(conn.getKeystorePath()), ksPasswordRaw)
                        .keyStoreType(conn.getKeystoreType())
                        .sslVerifyMode(conn.isHostnameVerificationEnabled() ? SslVerifyMode.FULL : SslVerifyMode.CA)
                        .build();
                configBuilder.sslOptions(sslOptions);
            }
            else if (conn.isHostnameVerificationEnabled()) {
                // Enforce strict hostname verification to prevent man-in-the-middle attacks.
                final var sslParameters = new SSLParameters();
                sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
                configBuilder.sslParameters(sslParameters);
            }

            if (!Strings.isNullOrEmpty(conn.getUser())) {
                configBuilder.user(conn.getUser());
            }

            if (!Strings.isNullOrEmpty(conn.getPassword())) {
                configBuilder.password(conn.getPassword());
            }

            if (conn.isClusterEnabled()) {
                // Build cluster from comma-separated host:port list
                final Set<HostAndPort> nodes = new HashSet<>();
                for (String part : conn.getAddress().split(",")) {
                    nodes.add(HostAndPort.from(part.trim()));
                }
                if (LOGGER.isInfoEnabled()) {
                    LOGGER.info("Redis Cluster mode enabled; nodes: {}", nodes);
                }
                final JedisCluster jedisCluster = new JedisCluster(nodes, configBuilder.build());
                // Try a simple command to ensure connectivity
                jedisCluster.ping();
                return new JedisClusterClient(jedisCluster);
            }

            // If multiple addresses are provided but cluster mode is disabled, use the first entry
            final String firstAddress = conn.getAddress().split(",")[0].trim();
            if (conn.getAddress().contains(",")) {
                LOGGER.warn("Multiple Redis addresses provided but cluster mode disabled; using the first address: {}", firstAddress);
            }
            final Jedis client = new Jedis(HostAndPort.from(firstAddress), configBuilder.build());

            // make sure that client is connected
            client.ping();

            try {
                client.clientSetname(clientName);
            }
            catch (JedisDataException e) {
                LOGGER.warn("Failed to set client name", e);
            }

            return new JedisClient(client);
        }
        catch (JedisConnectionException e) {
            throw new RedisClientConnectionException(e);
        }
    }
}
