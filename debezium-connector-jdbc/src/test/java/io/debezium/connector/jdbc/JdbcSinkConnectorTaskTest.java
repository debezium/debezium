/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.Map;

import javax.management.ObjectName;

import org.apache.kafka.connect.errors.ConnectException;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.dialect.PostgreSQLDialect;
import org.hibernate.engine.jdbc.connections.internal.UserSuppliedConnectionProviderImpl;
import org.hibernate.service.spi.Stoppable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.ConfigurationNames;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig.SchemaEvolutionMode;
import io.debezium.doc.FixFor;

/**
 * Unit tests for the lifecycle of {@link JdbcSinkConnectorTask}.
 */
@Tag("UnitTests")
public class JdbcSinkConnectorTaskTest {

    private static final String CONNECTOR_NAME = "jdbc-sink-task-test";

    private final JdbcSinkConnectorTask task = new JdbcSinkConnectorTask();

    @BeforeEach
    public void beforeEach() {
        TrackingConnectionProvider.created = 0;
        TrackingConnectionProvider.stopped = 0;
    }

    @AfterEach
    public void afterEach() {
        task.stop();
    }

    @Test
    @FixFor("debezium/dbz#3409")
    public void shouldCloseConnectionProviderWhenTargetTableValidationFailsOnStart() {
        assertThatThrownBy(() -> start(invalidValidateOnlyProperties()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("requires 'topics' or 'topics.regex'")
                .hasNoSuppressedExceptions();

        assertConnectionProviders(1, 1);
    }

    @Test
    @FixFor("debezium/dbz#3409")
    public void shouldReleaseResourcesAndAllowRestartWhenErrorReporterValidationFailsOnStart() throws Exception {
        final Map<String, String> invalidProperties = defaultProperties();
        invalidProperties.put("errors.deadletterqueue.topic.name", "dlq");

        assertThatThrownBy(() -> start(invalidProperties))
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("errors.deadletterqueue.topic.name")
                .hasNoSuppressedExceptions();

        assertConnectionProviders(1, 1);
        assertThat(isMetricsRegistered()).isFalse();

        start(defaultProperties());

        assertThat(task.getChangeEventSink()).isNotNull();
        assertThat(isMetricsRegistered()).isTrue();
        assertConnectionProviders(2, 1);
    }

    @Test
    @FixFor("debezium/dbz#3409")
    public void shouldKeepRunningTaskWhenItIsStartedAgainWithInvalidConfiguration() {
        start(defaultProperties());

        // Rejected while the configuration is read, before the task notices that it already runs
        final Map<String, String> invalidProperties = defaultProperties();
        invalidProperties.put(JdbcSinkConnectorConfig.COLLECTION_NAMING_STRATEGY, "does.not.Exist");
        assertThatThrownBy(() -> start(invalidProperties)).isInstanceOf(IllegalArgumentException.class);

        assertThat(task.getChangeEventSink()).isNotNull();
        assertConnectionProviders(1, 0);
    }

    @Test
    @FixFor("debezium/dbz#3409")
    public void shouldStopSafelyInAnyState() {
        assertThatCode(task::stop).doesNotThrowAnyException();

        assertThatThrownBy(() -> start(invalidValidateOnlyProperties())).isInstanceOf(DebeziumException.class);
        assertThatCode(task::stop).doesNotThrowAnyException();
        assertThatCode(task::stop).doesNotThrowAnyException();

        start(defaultProperties());
        assertThatCode(task::stop).doesNotThrowAnyException();
        assertThatCode(task::stop).doesNotThrowAnyException();

        assertConnectionProviders(2, 2);
    }

    private void start(Map<String, String> properties) {
        task.initialize(new JdbcSinkTaskTestContext(properties));
        task.start(properties);
    }

    private static void assertConnectionProviders(int created, int stopped) {
        assertThat(TrackingConnectionProvider.created).as("created connection providers").isEqualTo(created);
        assertThat(TrackingConnectionProvider.stopped).as("stopped connection providers").isEqualTo(stopped);
    }

    private static boolean isMetricsRegistered() throws Exception {
        return ManagementFactory.getPlatformMBeanServer()
                .isRegistered(new ObjectName("debezium.jdbc:type=connector-metrics,context=sink,server=" + CONNECTOR_NAME + ",task=0"));
    }

    private static Map<String, String> invalidValidateOnlyProperties() {
        final Map<String, String> properties = defaultProperties();
        properties.put(JdbcSinkConnectorConfig.SCHEMA_EVOLUTION, SchemaEvolutionMode.VALIDATE_ONLY.getValue());
        return properties;
    }

    private static Map<String, String> defaultProperties() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(ConfigurationNames.CONNECTOR_NAME_PROPERTY, CONNECTOR_NAME);
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:postgresql://localhost/unused");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "unused");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "unused");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PROVIDER, TrackingConnectionProvider.class.getName());
        // Lets Hibernate build the session factory without a database
        properties.put(AvailableSettings.DIALECT, PostgreSQLDialect.class.getName());
        properties.put(AvailableSettings.ALLOW_METADATA_ON_BOOT, "false");
        return properties;
    }

    /**
     * Counts how often Hibernate creates and stops the connection provider, which owns the connection pool.
     */
    public static class TrackingConnectionProvider extends UserSuppliedConnectionProviderImpl implements Stoppable {

        private static int created;
        private static int stopped;

        public TrackingConnectionProvider() {
            created++;
        }

        @Override
        public void stop() {
            stopped++;
        }
    }
}
