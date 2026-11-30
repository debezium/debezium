/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import java.io.File;
import java.util.HashSet;
import java.util.Set;

import javax.net.ssl.SSLParameters;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
 * Creates the Jedis-backed clients. All Jedis connection setup lives here rather than in
 * {@link RedisConnection}, so that {@link RedisConnection} carries no reference to a Jedis type and a
 * deployment that selects the Lettuce client can exclude the Jedis artifact.
 */
final class JedisClientFactory {

    private static final Logger LOGGER = LoggerFactory.getLogger(JedisClientFactory.class);

    private JedisClientFactory() {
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
    static RedisClient create(RedisConnection conn, String clientName) {
        try {
            final DefaultJedisClientConfig.Builder configBuilder = DefaultJedisClientConfig.builder()
                    .database(conn.dbIndex)
                    .connectionTimeoutMillis(conn.connectionTimeout)
                    .socketTimeoutMillis(conn.socketTimeout)
                    .ssl(conn.sslEnabled);

            final boolean configureSslOptions = conn.sslEnabled && (!Strings.isNullOrEmpty(conn.truststorePath) ||
                    !Strings.isNullOrEmpty(conn.keystorePath));

            // The SslOptions in Jedis override the default SSL context if explicitly configured.
            // - When a custom truststore or keystore is provided for the Jedis client, hostname verification
            // must also be configured explicitly through the SslOptions.
            // - If no custom truststore or keystore is provided, hostname verification will rely on the
            // SSLParameters, which use the truststore or keystore specified via system properties.
            if (configureSslOptions) {
                final var tsPasswordRaw = !Strings.isNullOrEmpty(conn.truststorePassword) ? conn.truststorePassword.toCharArray() : null;
                final var ksPasswordRaw = !Strings.isNullOrEmpty(conn.keystorePassword) ? conn.keystorePassword.toCharArray() : null;
                final var sslOptions = SslOptions.builder()
                        .truststore(new File(conn.truststorePath), tsPasswordRaw)
                        .trustStoreType(conn.truststoreType)
                        .keystore(new File(conn.keystorePath), ksPasswordRaw)
                        .keyStoreType(conn.keystoreType)
                        .sslVerifyMode(conn.hostnameVerificationEnabled ? SslVerifyMode.FULL : SslVerifyMode.CA)
                        .build();
                configBuilder.sslOptions(sslOptions);
            }
            else if (conn.hostnameVerificationEnabled) {
                // Enforce strict hostname verification to prevent man-in-the-middle attacks.
                final var sslParameters = new SSLParameters();
                sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
                configBuilder.sslParameters(sslParameters);
            }

            if (!Strings.isNullOrEmpty(conn.user)) {
                configBuilder.user(conn.user);
            }

            if (!Strings.isNullOrEmpty(conn.password)) {
                configBuilder.password(conn.password);
            }

            if (conn.clusterEnabled) {
                // Build cluster from comma-separated host:port list
                final Set<HostAndPort> nodes = new HashSet<>();
                for (String part : conn.address.split(",")) {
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
            final String firstAddress = conn.address.split(",")[0].trim();
            if (conn.address.contains(",")) {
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
