/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.sql.DataSource;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.assertj.db.type.AssertDbConnection;
import org.assertj.db.type.AssertDbConnectionFactory;
import org.assertj.db.type.lettercase.LetterCase;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import io.debezium.connector.jdbc.AbstractBaseJdbcSinkTest;
import io.debezium.connector.jdbc.JdbcKafkaSinkRecord;
import io.debezium.connector.jdbc.JdbcSinkConnector;
import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.JdbcSinkConnectorTask;
import io.debezium.connector.jdbc.JdbcSinkTaskTestContext;
import io.debezium.connector.jdbc.junit.jupiter.Sink;
import io.debezium.connector.jdbc.junit.jupiter.SinkType;
import io.debezium.sink.naming.CollectionNamingStrategy;
import io.debezium.sink.naming.DefaultCollectionNamingStrategy;

/**
 * Abstract JDBC Sink Connector integration test.
 *
 * @author Chris Cranford
 */
public abstract class AbstractJdbcSinkTest extends AbstractBaseJdbcSinkTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractJdbcSinkTest.class);

    private final Sink sink;
    private final CollectionNamingStrategy collectionNamingStrategy = new DefaultCollectionNamingStrategy();

    private JdbcSinkConnector sinkConnector;
    private SinkTask sinkTask;
    private DataSource dataSource;

    public AbstractJdbcSinkTest(Sink sink) {
        this.sink = sink;
    }

    @AfterEach
    public void afterEach() {
        stopSinkConnector();
        closeDataSource();
    }

    protected Sink getSink() {
        return sink;
    }

    /**
     * Returns the default, basic sink connector configuration to talk to the database instance
     * that was started by the TestContainers framework.
     */
    protected Map<String, String> getDefaultSinkConfig() {
        final Map<String, String> config = new LinkedHashMap<>();
        // Explicitly use the Jdbc URL from the sink as some databases may need to manipulate this
        // due to how instance vs databases are handled within the container, i.e. SQL Server.
        config.put(JdbcSinkConnectorConfig.CONNECTION_URL, sink.getJdbcUrl());
        config.put(JdbcSinkConnectorConfig.CONNECTION_USER, sink.getUsername());
        config.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, sink.getPassword());
        if (sink.getType().is(SinkType.ORACLE)) {
            // Each test opens a new pool; too many connections in a short time make the Oracle listener refuse new ones
            config.put(JdbcSinkConnectorConfig.CONNECTION_POOL_MIN_SIZE, "1");
            config.put(JdbcSinkConnectorConfig.CONNECTION_POOL_MAX_SIZE, "1");
        }
        return config;
    }

    protected Map<String, String> mergeWithDefaultConfig(Map<String, String> properties) {
        final Map<String, String> config = getDefaultSinkConfig();
        config.putAll(properties);
        return config;
    }

    /**
     * Returns a {@link DataSource} to access the sink connector's database instance started by the
     * TestContainers framework.
     */
    protected DataSource dataSource() {
        try {
            if (dataSource == null) {
                dataSource = createDataSource();
            }
            return dataSource;
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to create data source", e);
        }
    }

    private DataSource createDataSource() throws SQLException {
        final Map<String, String> config = getDefaultSinkConfig();

        LOGGER.info("Creating data source");
        return AgroalDataSource.from(new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration(cp -> cp
                        .minSize(0)
                        .maxSize(5)
                        .connectionFactoryConfiguration(cf -> cf
                                .jdbcUrl(config.get(JdbcSinkConnectorConfig.CONNECTION_URL))
                                .principal(new NamePrincipal(config.get(JdbcSinkConnectorConfig.CONNECTION_USER)))
                                .credential(new SimplePassword(config.get(JdbcSinkConnectorConfig.CONNECTION_PASSWORD))))));
    }

    private void closeDataSource() {
        if (dataSource != null) {
            try {
                dataSource.unwrap(AgroalDataSource.class).close();
                LOGGER.info("Closed data source");
            }
            catch (SQLException e) {
                LOGGER.error("Failed to close data source", e);
            }
        }
    }

    protected AssertDbConnection assertDbConnection() {
        return AssertDbConnectionFactory.of(dataSource()).create();
    }

    protected AssertDbConnection assertDbConnection(LetterCase tableLetterCase, LetterCase columnLetterCase, LetterCase primaryKeyLetterCase) {
        return AssertDbConnectionFactory.of(dataSource())
                .letterCase(tableLetterCase, columnLetterCase, primaryKeyLetterCase)
                .create();
    }

    /**
     * Start the sink connector with the provided properties
     *
     * @param properties the sink connector's configuration properties
     */
    protected void startSinkConnector(Map<String, String> properties) {
        sinkConnector = new JdbcSinkConnector();
        sinkConnector.start(properties);
        try {
            sinkTask = (SinkTask) sinkConnector.taskClass().getConstructor().newInstance();
            // Initialize sink task with a mock context
            sinkTask.initialize(createTaskContext(properties));
            sinkTask.start(properties);
        }
        catch (Exception e) {
            // Kafka Connect also stops a task that failed to start
            stopSinkConnector();
            throw new RuntimeException(e);
        }
    }

    /**
     * Creates the mock sink task context used to initialize the sink task; subclasses may override
     * to customize the context, e.g. to provide an errant record reporter.
     */
    protected JdbcSinkTaskTestContext createTaskContext(Map<String, String> properties) {
        return new JdbcSinkTaskTestContext(properties);
    }

    /**
     * Stops the sink connector.
     */
    protected void stopSinkConnector() {
        if (sinkConnector != null) {
            if (sinkTask != null) {
                sinkTask.stop();
                sinkTask = null;
            }
            sinkConnector.stop();
            sinkConnector = null;
        }
    }

    /**
     * Consumes the provided {@link SinkRecord} by the JDBC sink connector task.
     */
    protected void consume(JdbcKafkaSinkRecord record) {
        if (record != null) {
            consume(Collections.singletonList(record));
        }
    }

    /**
     * Opens a topic partition for the JDBC sink connector task.
     *
     * @param topicName the topic name to assign
     */
    protected void openSinkConnector(String topicName) {
        sinkTask.open(List.of(new TopicPartition(topicName, 0)));
    }

    /**
     * Returns the running sink task, for tests that need to drive {@code put} and {@code preCommit} directly.
     */
    protected SinkTask getSinkTask() {
        return sinkTask;
    }

    /**
     * Consumes the provided collection of {@link SinkRecord} by the JDBC sink connector task.
     */
    protected void consume(List<JdbcKafkaSinkRecord> records) {
        List<SinkRecord> kafkaRecords = records.stream().map(JdbcKafkaSinkRecord::getOriginalKafkaRecord).toList();
        sinkTask.put(kafkaRecords);
        sinkTask.preCommit(Map.of());
        if (sinkTask instanceof JdbcSinkConnectorTask jdbcTask && jdbcTask.getLastProcessingException() != null) {
            throw new RuntimeException("JDBC sink threw an exception processing the data", jdbcTask.getLastProcessingException());
        }
    }

    protected String destinationTableName(JdbcKafkaSinkRecord record) {
        // todo: pass the configuration in from the test
        final JdbcSinkConnectorConfig config = getConfig(getDefaultSinkConfig());
        return sink.formatTableName(collectionNamingStrategy.resolveCollectionName(record, config.getCollectionNameFormat()));
    }

    protected void assertSinkConnectorIsRunning() {
        assertThat(sinkConnector).as("Sink connector is not currently running").isNotNull();
    }

    protected int getBatchCount() {
        if (sinkTask instanceof JdbcSinkConnectorTask jdbcTask && jdbcTask.getChangeEventSink() != null) {
            return jdbcTask.getChangeEventSink().getBatchCount();
        }
        return -1;
    }

    protected int getTotalRecordsWritten() {
        if (sinkTask instanceof JdbcSinkConnectorTask jdbcTask && jdbcTask.getChangeEventSink() != null) {
            return jdbcTask.getChangeEventSink().getTotalRecordsWritten();
        }
        return -1;
    }

    protected int getTotalRecordsReported() {
        if (sinkTask instanceof JdbcSinkConnectorTask jdbcTask && jdbcTask.getChangeEventSink() != null) {
            return jdbcTask.getChangeEventSink().getTotalRecordsReported();
        }
        return -1;
    }

}
