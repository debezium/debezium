/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import javax.management.InstanceNotFoundException;
import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.apache.kafka.common.annotation.SuppressKafkaInternalApiUsage;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonDeserializer;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.config.EmbeddedWorkerConfig;
import io.debezium.converter.kafka.KafkaConnectConverterAdapter;
import io.debezium.data.VerifyRecord;
import io.debezium.embedded.util.MetricsHelper;
import io.debezium.engine.DebeziumEngine;
import io.debezium.function.BooleanConsumer;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.txmetadata.TransactionStatus;
import io.debezium.pipeline.txmetadata.TransactionStructMaker;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.storage.kafka.KafkaConnectOffsetStorageReaderAdapter;
import io.debezium.storage.kafka.KafkaConnectOffsetStorageWriterAdapter;
import io.debezium.storage.kafka.KafkaConnectStorageAdapter;
import io.debezium.storage.kafka.offset.KafkaFileOffsetProvider;
import io.debezium.util.LoggingContext;
import io.debezium.util.Testing;

/**
 * An abstract base class for unit testing {@link SourceConnector} implementations using the {@link DebeziumEngine}
 * with local file storage.
 * <p>
 * To use this abstract class, simply create a test class that extends it, and add one or more test methods that
 * {@link #start(Class, Configuration) starts the connector} using your connector's custom configuration.
 * Then, your test methods can call {@link #consumeRecords(int, Consumer)} to consume the specified number
 * of records (the supplied function gives you a chance to do something with the record).
 *
 * @author Randall Hauch
 */
@SuppressKafkaInternalApiUsage("offset storage and JsonConverter cannot be inlined")
public abstract class AbstractConnectorTest implements Testing {

    protected Path OFFSET_STORE_PATH = Testing.Files.createTestingPath("file-connector-offsets.txt").toAbsolutePath();
    private static final String TEST_PROPERTY_PREFIX = "debezium.test.";

    private ExecutorService executor;
    protected Configuration config;
    protected TestingDebeziumEngine<SourceRecord> engine;
    protected BlockingQueue<SourceRecord> consumedLines;
    protected long pollTimeoutInMs = TimeUnit.SECONDS.toMillis(10);
    protected final Logger logger = LoggerFactory.getLogger(getClass());
    protected final AtomicBoolean isEngineRunning = new AtomicBoolean(false);
    private final AtomicBoolean stopRequestedByConsumer = new AtomicBoolean(false);
    private final AtomicReference<Throwable> lastEngineFailure = new AtomicReference<>();
    private CountDownLatch latch;
    private JsonConverter keyJsonConverter = new JsonConverter();
    private JsonConverter valueJsonConverter = new JsonConverter();
    private JsonDeserializer keyJsonDeserializer = new JsonDeserializer();
    private JsonDeserializer valueJsonDeserializer = new JsonDeserializer();
    private boolean skipAvroValidation = false;

    /**
     * Creates instance of {@link DebeziumEngine} which should be used for testing across the testsuite.
     */
    protected abstract TestingDebeziumEngine<SourceRecord> createEngine(DebeziumEngine.Builder<SourceRecord> builder);

    /**
     * Creates instance of {@link DebeziumEngine.Builder} which corresponds to the {@link DebeziumEngine} provided
     * by the {@link #createEngine(DebeziumEngine.Builder)} method.
     */
    protected abstract DebeziumEngine.Builder<SourceRecord> createEngineBuilder();

    /**
     * Minimum time a connector's streaming must have been connected before the harness stops it, see
     * {@link #awaitMinimumStreamingConnectedTime()}. Zero, the default, disables the guard.
     */
    private static final long STREAMING_MIN_CONNECTED_MS = Long.getLong(TEST_PROPERTY_PREFIX + "streaming.min.connected.ms", 0L);

    private volatile Thread streamingConnectedWatcher;
    private volatile long streamingConnectedSinceNanos = -1;

    /**
     * Records when the streaming {@code Connected} metric of the running connector turns true, by polling every
     * streaming metrics MBean. Only runs when {@link #STREAMING_MIN_CONNECTED_MS} is set.
     */
    private void startStreamingConnectedWatcher() {
        if (STREAMING_MIN_CONNECTED_MS <= 0) {
            return;
        }
        final ObjectName streamingMetrics;
        try {
            streamingMetrics = new ObjectName("debezium.*:type=connector-metrics,context=streaming,*");
        }
        catch (JMException e) {
            throw new IllegalStateException(e);
        }
        streamingConnectedSinceNanos = -1;
        final var watcher = new Thread(() -> {
            final var mbeanServer = ManagementFactory.getPlatformMBeanServer();
            while (!Thread.currentThread().isInterrupted()) {
                boolean connected = false;
                try {
                    for (ObjectName name : mbeanServer.queryNames(streamingMetrics, null)) {
                        if (Boolean.TRUE.equals(mbeanServer.getAttribute(name, "Connected"))) {
                            connected = true;
                            break;
                        }
                    }
                }
                catch (JMException ignored) {
                }
                if (connected && streamingConnectedSinceNanos < 0) {
                    streamingConnectedSinceNanos = System.nanoTime();
                }
                else if (!connected) {
                    streamingConnectedSinceNanos = -1;
                }
                try {
                    Thread.sleep(20);
                }
                catch (InterruptedException e) {
                    return;
                }
            }
        }, "streaming-connected-watcher");
        watcher.setDaemon(true);
        watcher.start();
        streamingConnectedWatcher = watcher;
    }

    private void stopStreamingConnectedWatcher() {
        final var watcher = streamingConnectedWatcher;
        streamingConnectedWatcher = null;
        if (watcher != null) {
            watcher.interrupt();
        }
    }

    /**
     * Delays the stop until streaming has been connected for at least {@link #STREAMING_MIN_CONNECTED_MS}. Oracle XStream
     * restarts its capture right after every attach, and a detach during that restart can leave the next connector
     * without data for 80 seconds.
     */
    private void awaitMinimumStreamingConnectedTime() {
        final var since = streamingConnectedSinceNanos;
        if (STREAMING_MIN_CONNECTED_MS <= 0 || streamingConnectedWatcher == null || since < 0) {
            return;
        }
        final var remainingMs = STREAMING_MIN_CONNECTED_MS - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since);
        if (remainingMs > 0) {
            logger.info("Delaying the connector stop by {} ms, streaming has been connected for less than {} ms", remainingMs, STREAMING_MIN_CONNECTED_MS);
            try {
                Thread.sleep(remainingMs);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @BeforeEach
    public final void initializeConnectorTestFramework() {
        LoggingContext.forConnector(getClass().getSimpleName(), getTestDatabaseName(), "test");
        keyJsonConverter = new JsonConverter();
        valueJsonConverter = new JsonConverter();
        keyJsonDeserializer = new JsonDeserializer();
        valueJsonDeserializer = new JsonDeserializer();
        Configuration converterConfig = Configuration.create().build();
        Configuration deserializerConfig = Configuration.create().build();
        keyJsonConverter.configure(converterConfig.asMap(), true);
        valueJsonConverter.configure(converterConfig.asMap(), false);
        keyJsonDeserializer.configure(deserializerConfig.asMap(), true);
        valueJsonDeserializer.configure(deserializerConfig.asMap(), false);

        resetBeforeEachTest();
        lastEngineFailure.set(null);
        consumedLines = new ArrayBlockingQueue<>(getMaximumEnqueuedRecordCount());
        OFFSET_STORE_PATH = getOffsetStorePath();
        Testing.Files.delete(OFFSET_STORE_PATH);
        OFFSET_STORE_PATH.getParent().toFile().mkdirs();
    }

    /**
     * Stop the connector and block until the connector has completely stopped.
     */
    @AfterEach
    public final void stopConnector() {
        stopConnector(null);
    }

    /**
     * Stop the connector, and return whether the connector was successfully stopped.
     *
     * @param callback the function that should be called with whether the connector was successfully stopped; may be null
     */
    public void stopConnector(BooleanConsumer callback) {
        try {
            awaitMinimumStreamingConnectedTime();
            stopStreamingConnectedWatcher();
            logger.info("Stopping the connector");
            // Try to stop the connector ...
            if (engine != null && isEngineRunning.get()) {
                logger.info("Stopping the engine");
                try {
                    // The stop-record exception already requests shutdown; closing an async engine again while stopping fails.
                    if (!stopRequestedByConsumer.get()) {
                        try {
                            engine.close();
                        }
                        catch (IllegalStateException e) {
                            // The consumer may request shutdown after the check above, concurrently with close().
                            if (!stopRequestedByConsumer.get()) {
                                throw e;
                            }
                        }
                    }
                    // Oracle connector needs longer time to complete shutdown
                    Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> !isEngineRunning.get());
                }
                catch (IOException e) {
                    logger.warn("Failed during engine stop", e);
                    Thread.currentThread().interrupt();
                }
                catch (ConditionTimeoutException e) {
                    logger.warn("Engine has not stopped on time");
                    Thread.currentThread().interrupt();
                }
            }
            if (executor != null) {
                logger.info("Interrupting the engine");
                List<Runnable> neverRunTasks = executor.shutdownNow();
                assertThat(neverRunTasks).isEmpty();
                try {
                    long waitStart = System.currentTimeMillis();
                    long timeout = config != null ? config.getLong(EmbeddedEngineConfig.WAIT_FOR_COMPLETION_BEFORE_INTERRUPT_MS)
                            : (long) EmbeddedEngineConfig.WAIT_FOR_COMPLETION_BEFORE_INTERRUPT_MS.defaultValue();
                    while (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                        // wait for completion ...
                        if (System.currentTimeMillis() - waitStart > timeout) {
                            break;
                        }

                    }
                    executor.shutdownNow();
                }
                catch (InterruptedException e) {
                    logger.warn("Executor has not stopped on time");
                    Thread.currentThread().interrupt();
                }
            }
            if (engine != null && isEngineRunning.get()) {
                logger.info("Waiting for engine to stop");
                try {
                    Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> !isEngineRunning.get());
                }
                catch (ConditionTimeoutException e) {
                    logger.warn("Connector has not stopped on time");
                    Thread.currentThread().interrupt();
                }
            }
            if (callback != null) {
                callback.accept(engine != null && isEngineRunning.get());
            }
        }
        finally {
            engine = null;
            executor = null;
        }
    }

    /**
     * Cleanup internal state for this class when engine is terminated in another way than by calling {@code stopConnector()} method,
     * e.g. when the engine is stopped by throwing an exception. If the state is not cleaned up properly, engine cannot be started again
     * as {@code start()} method checks this internal state first.
     */
    public void cleanupTestFwkState() {
        engine = null;
        executor = null;
    }

    /**
     * Get the maximum number of messages that can be obtained from the connector and held in-memory before they are
     * consumed by test methods using {@link #consumeRecord()}, {@link #consumeRecords(int)}, or
     * {@link #consumeRecords(int, Consumer)}.
     *
     * <p>
     * By default this method return {@code 100}.
     *
     * @return the maximum number of records that can be enqueued
     */
    protected int getMaximumEnqueuedRecordCount() {
        return 100;
    }

    /**
     * Returns the error with which the engine most recently completed during the current test, if any.
     * <p>
     * The error is cleared before each test, so it can be inspected by test fixtures after a test
     * failed to determine whether the connector stopped due to a specific error.
     *
     * @return the most recent engine failure during the current test, or empty if the engine has not failed
     */
    public Optional<Throwable> getLastEngineFailure() {
        return Optional.ofNullable(lastEngineFailure.get());
    }

    /**
     * Create a {@link DebeziumEngine.CompletionCallback} that logs when the engine fails to start the connector or when the connector
     * stops running after completing successfully or due to an error
     *
     * @return the logging {@link DebeziumEngine.CompletionCallback}
     */
    protected DebeziumEngine.CompletionCallback loggingCompletion() {
        return (success, msg, error) -> {
            if (success) {
                logger.info(msg);
            }
            else {
                logger.error(msg, error);
            }
        };
    }

    /**
     * Start the connector using the supplied connector configuration, where upon completion the status of the connector is
     * logged.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig) {
        start(connectorClass, connectorConfig, loggingCompletion(), null);
    }

    /**
     * Start the connector using the supplied connector configuration, where upon completion the status of the connector is
     * logged. Records arriving after connector stop must not be ignored.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     */
    protected void startAndConsumeTillEnd(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig) {
        start(connectorClass, connectorConfig, loggingCompletion(), null, x -> {
        }, false);
    }

    /**
     * Start the connector using the supplied connector configuration, where upon completion the status of the connector is
     * logged. The connector will stop immediately when the supplied predicate returns true.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         Predicate<SourceRecord> isStopRecord) {
        start(connectorClass, connectorConfig, loggingCompletion(), isStopRecord);
    }

    /**
    * Start the connector using the supplied connector configuration, where upon completion the status of the connector is
    * logged.
    *
    * @param connectorClass    the connector class; may not be null
    * @param connectorConfig   the configuration for the connector; may not be null
    * @param connectorCallback {@link io.debezium.engine.DebeziumEngine.ConnectorCallback} instance; may be null
    */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig, DebeziumEngine.ConnectorCallback connectorCallback) {
        start(connectorClass, connectorConfig, loggingCompletion(), null, connectorCallback);
    }

    /**
     * Start the connector using the supplied connector configuration, where upon completion the status of the connector is
     * logged. Records arriving after connector stop must not be ignored.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     */
    protected void startAndConsumeTillEnd(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                                          Predicate<SourceRecord> isStopRecord) {
        start(connectorClass, connectorConfig, loggingCompletion(), isStopRecord, x -> {
        }, false);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param callback the function that will be called when the engine fails to start the connector or when the connector
     *            stops running after completing successfully or due to an error; may be null
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.CompletionCallback callback) {
        start(connectorClass, connectorConfig, callback, null);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     * @param callback the function that will be called when the engine fails to start the connector or when the connector
     *            stops running after completing successfully or due to an error; may be null
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.CompletionCallback callback, Predicate<SourceRecord> isStopRecord) {
        start(connectorClass, connectorConfig, callback, isStopRecord, x -> {
        }, true);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     * @param callback the function that will be called when the engine fails to start the connector or when the connector
     *            stops running after completing successfully or due to an error; may be null
     * @param connectorCallback {@link io.debezium.engine.DebeziumEngine.ConnectorCallback} instance; may be null
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.CompletionCallback callback, Predicate<SourceRecord> isStopRecord,
                         DebeziumEngine.ConnectorCallback connectorCallback) {
        start(connectorClass, connectorConfig, callback, isStopRecord, x -> {
        }, true, null, connectorCallback);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param changeConsumer {@link io.debezium.engine.DebeziumEngine.ChangeConsumer} invoked when a record arrives and is stored in the queue
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.ChangeConsumer<SourceRecord> changeConsumer) {
        start(connectorClass, connectorConfig, loggingCompletion(), null, x -> {
        }, true, changeConsumer, null);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     * @param callback the function that will be called when the engine fails to start the connector or when the connector
     *            stops running after completing successfully or due to an error; may be null
     * @param recordArrivedListener function invoked when a record arrives and is stored in the queue
     * @param ignoreRecordsAfterStop {@code true} if records arriving after stop should be ignored
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.CompletionCallback callback, Predicate<SourceRecord> isStopRecord,
                         Consumer<SourceRecord> recordArrivedListener, boolean ignoreRecordsAfterStop) {
        start(connectorClass, connectorConfig, callback, isStopRecord, recordArrivedListener, ignoreRecordsAfterStop, null, null);
    }

    /**
     * Start the connector using the supplied connector configuration.
     *
     * @param connectorClass the connector class; may not be null
     * @param connectorConfig the configuration for the connector; may not be null
     * @param isStopRecord the function that will be called to determine if the connector should be stopped before processing
     *            this record; may be null if not needed
     * @param callback the function that will be called when the engine fails to start the connector or when the connector
     *            stops running after completing successfully or due to an error; may be null
     * @param recordArrivedListener function invoked when a record arrives and is stored in the queue
     * @param ignoreRecordsAfterStop {@code true} if records arriving after stop should be ignored
     * @param changeConsumer {@link io.debezium.engine.DebeziumEngine.ChangeConsumer} invoked when a record arrives and is stored in the queue
     */
    protected void start(Class<? extends SourceConnector> connectorClass, Configuration connectorConfig,
                         DebeziumEngine.CompletionCallback callback, Predicate<SourceRecord> isStopRecord,
                         Consumer<SourceRecord> recordArrivedListener, boolean ignoreRecordsAfterStop,
                         DebeziumEngine.ChangeConsumer changeConsumer, DebeziumEngine.ConnectorCallback connectorCallback) {
        config = Configuration.copy(connectorConfig)
                .with(EmbeddedEngineConfig.ENGINE_NAME, "testing-connector")
                .with(EmbeddedEngineConfig.CONNECTOR_CLASS, connectorClass.getName())
                .with(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH)
                .with(EmbeddedEngineConfig.OFFSET_FLUSH_INTERVAL_MS, 0)
                .build();
        latch = new CountDownLatch(1);
        stopRequestedByConsumer.set(false);
        DebeziumEngine.CompletionCallback wrapperCallback = (success, msg, error) -> {
            try {
                if (callback != null) {
                    callback.handle(success, msg, error);
                }
            }
            finally {
                if (!success && error != null) {
                    lastEngineFailure.set(error);
                }
                if (!success) {
                    // we only unblock if there was an error; in all other cases we're unblocking when tasks polling has started
                    latch.countDown();
                }
            }
            Testing.debug("Stopped connector");
        };

        DebeziumEngine.ConnectorCallback wrapperConnectorCallback = new DebeziumEngine.ConnectorCallback() {
            @Override
            public void taskStarted() {
                if (connectorCallback != null) {
                    connectorCallback.taskStarted();
                }
            }

            @Override
            public void pollingStarted() {
                // all tasks have started and the engine can be stopped, so we can continue
                if (connectorCallback != null) {
                    connectorCallback.pollingStarted();
                }
                latch.countDown();
            }

            @Override
            public void connectorStarted() {
                // it should never happen we run the callback on already running engine
                isEngineRunning.compareAndExchange(false, true);
            }

            @Override
            public void connectorStopped() {
                // while it can happen that stop callback is called on engine which doesn't run (e.g. when exception is thrown during the start)
                isEngineRunning.set(false);
            }
        };

        // Create the connector ...
        DebeziumEngine.Builder<SourceRecord> builder = createEngineBuilder();
        builder.using(config.asProperties())
                .notifying(getConsumer(isStopRecord, recordArrivedListener, ignoreRecordsAfterStop))
                .using(this.getClass().getClassLoader())
                .using(wrapperCallback)
                .using(wrapperConnectorCallback);
        if (changeConsumer != null) {
            builder.notifying(changeConsumer);
        }
        engine = createEngine(builder);

        // Submit the connector for asynchronous execution ...
        assertThat(executor).isNull();
        executor = Executors.newFixedThreadPool(1);
        executor.execute(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), getTestDatabaseName(), "engine");
            engine.run();
        });
        startStreamingConnectedWatcher();
        try {
            if (!latch.await(5, TimeUnit.MINUTES)) {
                // maybe it takes more time to start up, so just log a warning and continue
                logger.warn("The connector did not finish starting its task(s) or complete in the expected amount of time");
            }
        }
        catch (InterruptedException e) {
            if (Thread.interrupted()) {
                fail("Interrupted while waiting for engine startup");
            }
        }
    }

    protected Consumer<SourceRecord> getConsumer(Predicate<SourceRecord> isStopRecord, Consumer<SourceRecord> recordArrivedListener, boolean ignoreRecordsAfterStop) {
        return (record) -> {
            if (isStopRecord != null && isStopRecord.test(record)) {
                stopRequestedByConsumer.set(true);
                logger.error("Stopping connector after record as requested");
                throw new ConnectException("Stopping connector after record as requested");
            }
            // Test stopped the connector, remaining records are ignored
            if (ignoreRecordsAfterStop && (!isEngineRunning.get() || Thread.currentThread().isInterrupted())) {
                return;
            }
            while (!consumedLines.offer(record)) {
                if (ignoreRecordsAfterStop && (!isEngineRunning.get() || Thread.currentThread().isInterrupted())) {
                    return;
                }
            }
            recordArrivedListener.accept(record);
        };
    }

    /**
     * Set the maximum amount of time that the {@link #consumeRecord()}, {@link #consumeRecords(int)}, and
     * {@link #consumeRecords(int, Consumer)} methods block while waiting for each record before returning <code>null</code>.
     *
     * @param timeout the timeout; must be positive
     * @param unit the time unit; may not be null
     */
    protected void setConsumeTimeout(long timeout, TimeUnit unit) {
        if (timeout < 0) {
            throw new IllegalArgumentException("The timeout may not be negative");
        }
        pollTimeoutInMs = unit.toMillis(timeout);
    }

    /**
     * Consume a single record from the connector.
     *
     * @return the next record that was returned from the connector, or null if no such record has been produced by the connector
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecord consumeRecord() throws InterruptedException {
        return consumedLines.poll(pollTimeoutInMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Try to consume the specified number of records from the connector, and return the actual number of records that were
     * consumed. Use this method when your test does not care what the records might contain.
     *
     * @param numberOfRecords the number of records that should be consumed
     * @return the actual number of records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeRecords(int numberOfRecords) throws InterruptedException {
        return consumeRecords(numberOfRecords, null);
    }

    /**
     * Try to consume the specified number of records from the connector, calling the given function for each, and return the
     * actual number of records that were consumed.
     * For slower connectors it is possible to receive no records from the connector multiple times in a row
     * till the waiting is terminated.
     *
     * @param numberOfRecords the number of records that should be consumed
     * @param breakAfterNulls the number of allowed runs when no records are received
     * @param recordConsumer the function that should be called with each consumed record
     * @param assertRecords true if records serialization should be verified
     * @return the actual number of records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeRecords(int numberOfRecords, int breakAfterNulls, Consumer<SourceRecord> recordConsumer, boolean assertRecords) throws InterruptedException {
        return consumeRecordsUntil(
                (recordsConsumed, record) -> recordsConsumed >= numberOfRecords,
                (recordsConsumed, record) -> "Consumed record " + recordsConsumed + " / " + numberOfRecords + " ("
                        + (numberOfRecords - recordsConsumed) + " more)",
                breakAfterNulls,
                recordConsumer, assertRecords);
    }

    /**
     * Try to consume the records from the connector, until a condition is satisfied.
     * For slower connectors it is possible to receive no records from the connector multiple times in a row
     * till the waiting is terminated.
     *
     * @param condition the condition that decides that consuming has finished
     * @param logMessage diagnostic message printed
     * @param breakAfterNulls the number of allowed runs when no records are received
     * @param recordConsumer the function that should be called with each consumed record
     * @param assertRecords true if records serialization should be verified
     * @return the actual number of records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeRecordsUntil(BiPredicate<Integer, SourceRecord> condition,
                                      BiFunction<Integer, SourceRecord, String> logMessage, int breakAfterNulls,
                                      Consumer<SourceRecord> recordConsumer, boolean assertRecords)
            throws InterruptedException {
        return consumeRecordsUntil(condition, logMessage, breakAfterNulls, recordConsumer, assertRecords, null);
    }

    /**
     * Try to consume the records from the connector, until a condition is satisfied or the maximum wait time has elapsed.
     * Unlike {@link #consumeRecordsUntil(BiPredicate, BiFunction, int, Consumer, boolean)}, consuming also stops once
     * {@code maxWait} has passed, even if records such as heartbeats keep arriving.
     *
     * @param condition the condition that decides that consuming has finished
     * @param logMessage diagnostic message printed
     * @param breakAfterNulls the number of allowed runs when no records are received
     * @param recordConsumer the function that should be called with each consumed record
     * @param assertRecords true if records serialization should be verified
     * @param maxWait the maximum time to consume records; null means no limit
     * @return the actual number of records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeRecordsUntil(BiPredicate<Integer, SourceRecord> condition,
                                      BiFunction<Integer, SourceRecord, String> logMessage, int breakAfterNulls,
                                      Consumer<SourceRecord> recordConsumer, boolean assertRecords, Duration maxWait)
            throws InterruptedException {
        final long startTime = System.nanoTime();
        int recordsConsumed = 0;
        int nullReturn = 0;
        boolean isLastRecord = false;
        while (!isLastRecord) {
            long pollTimeout = pollTimeoutInMs;
            if (maxWait != null) {
                final long remainingMs = maxWait.minusNanos(System.nanoTime() - startTime).toMillis();
                if (remainingMs <= 0) {
                    break;
                }
                pollTimeout = Math.min(pollTimeout, remainingMs);
            }
            SourceRecord record = consumedLines.poll(pollTimeout, TimeUnit.MILLISECONDS);
            if (record != null) {
                nullReturn = 0;
                ++recordsConsumed;
                if (recordConsumer != null) {
                    recordConsumer.accept(record);
                }
                if (Testing.Debug.isEnabled()) {
                    Testing.debug(logMessage.apply(recordsConsumed, record));
                    debug(record);
                }
                else if (Testing.Print.isEnabled()) {
                    Testing.print(logMessage.apply(recordsConsumed, record));
                    print(record);
                }
                if (assertRecords) {
                    VerifyRecord.isValid(record, skipAvroValidation);
                }
                isLastRecord = condition.test(recordsConsumed, record);
            }
            else {
                if (++nullReturn >= breakAfterNulls) {
                    return recordsConsumed;
                }
                if (!isEngineRunning.get()) {
                    break;
                }
            }
        }
        return recordsConsumed;
    }

    /**
     * Try to consume the specified number of records from the connector, calling the given function for each, and return the
     * actual number of records that were consumed.
     * For slower connectors it is possible to receive no records from the connector at most 3 times in a row
     * till the waiting is terminated.
     *
     * @param numberOfRecords the number of records that should be consumed
     * @param recordConsumer the function that should be called with each consumed record
     * @return the actual number of records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeRecords(int numberOfRecords, Consumer<SourceRecord> recordConsumer) throws InterruptedException {
        int breakAfterNulls = waitTimeForRecordsAfterNulls();
        return consumeRecords(numberOfRecords, breakAfterNulls, recordConsumer, true);
    }

    /**
     * Try to consume and capture exactly the specified number of records from the connector.
     *
     * @param numRecords the number of records that should be consumed
     * @param breakAfterNulls how many times to wait when no records arrive from the connector
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsByTopic(int numRecords, int breakAfterNulls) throws InterruptedException {
        SourceRecords records = new SourceRecords();
        consumeRecords(numRecords, breakAfterNulls, records::add, true);
        return records;
    }

    /**
     * Try to consume and capture all available records from the connector.
     *
     *
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeAvailableRecordsByTopic() throws InterruptedException {
        SourceRecords records = new SourceRecords();
        consumeAvailableRecords(records::add);
        return records;
    }

    /**
     * Try to consume and capture exactly the specified number of records from the connector.
     *
     * @param numRecords the number of records that should be consumed
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsByTopic(int numRecords) throws InterruptedException {
        SourceRecords records = new SourceRecords();
        consumeRecords(numRecords, records::add);
        return records;
    }

    /**
     * Try to consume and capture exactly the specified number of records from the connector.
     * The initial records are skipped until the condition is satisfied.
     * This is most useful in corner cases when there can be a duplicate records between snapshot
     * and streaming switch.
     *
     * @param recordsToRead the number of records that should be consumed
     * @param tripCondition condition to satisfy to stop skipping records
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsButSkipUntil(int recordsToRead, BiPredicate<Struct, Struct> tripCondition) throws InterruptedException {
        final var records = new SourceRecords();
        final var skipRecords = new AtomicBoolean(true);
        consumeRecords(recordsToRead, record -> {
            if (skipRecords.get()) {
                if (tripCondition.test((Struct) record.key(), (Struct) record.value())) {
                    skipRecords.set(false);
                }
                else {
                    Testing.print("Skipped record");
                    print(record);
                    Testing.debug("Skipped record");
                    debug(record);
                }
            }
            if (!skipRecords.get()) {
                records.add(record);
            }
        });
        recordsToRead -= records.allRecordsInOrder().size();
        if (recordsToRead > 0) {
            consumeRecords(recordsToRead, records::add);
        }
        return records;
    }

    /**
     * Try to consume and capture records until a condition is satisfied.
     *
     * @param condition condition that must be satisfied to terminate reading
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsByTopicUntil(BiPredicate<Integer, SourceRecord> condition) throws InterruptedException {
        return consumeRecordsByTopicUntil(condition, null);
    }

    /**
     * Try to consume and capture records until a condition is satisfied or the maximum wait time has elapsed.
     * Use this instead of {@link #consumeRecordsByTopicUntil(BiPredicate)} when records such as heartbeats may keep
     * arriving while the expected record never does.
     *
     * @param condition condition that must be satisfied to terminate reading
     * @param maxWait the maximum time to consume records; null means no limit
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsByTopicUntil(BiPredicate<Integer, SourceRecord> condition, Duration maxWait) throws InterruptedException {
        SourceRecords records = new SourceRecords();
        consumeRecordsUntil(
                condition,
                (recordsConsumed, record) -> "Consumed " + (condition.test(recordsConsumed, record) ? "last " : "") + "record " + recordsConsumed,
                waitTimeForRecordsAfterNulls(),
                records::add,
                true,
                maxWait);
        return records;
    }

    /**
     * Try to consume and capture exactly the specified number of records from the connector.
     *
     * @param numRecords the number of records that should be consumed
     * @return the collector into which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeRecordsByTopic(int numRecords, boolean assertRecords) throws InterruptedException {
        SourceRecords records = new SourceRecords();
        int breakAfterNulls = waitTimeForRecordsAfterNulls();
        consumeRecords(numRecords, breakAfterNulls, records::add, assertRecords);
        return records;
    }

    /**
     * Try to consume and capture exactly the specified number of Dml records from the connector.
     *
     * While transaction metadata topic records are captured by this method, the {@code numDmlRecords} should not
     * include the expected number of records emitted to the transaction topic.
     *
     * @param numDmlRecords the number of Dml records that should be consumed
     * @return the collector to which the records were captured; never null
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected SourceRecords consumeDmlRecordsByTopic(int numDmlRecords) throws InterruptedException {
        SourceRecords records = new SourceRecords();
        consumeDmlRecordsByTopic(numDmlRecords, records::add);
        return records;
    }

    /**
     * Try to consume the specified number of records from the connector, calling the given function for each, and return the
     * actual number of Dml records that were consumed.
     * For slower connectors it is possible to receive no records from the connector at most 3 times in a row
     * till the waiting is terminated.
     *
     * @param numberDmlRecords the number of Dml records that should be consumed
     * @param recordConsumer the function that should be called for each consumed record
     * @return the actual number of Dml records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeDmlRecordsByTopic(int numberDmlRecords, Consumer<SourceRecord> recordConsumer) throws InterruptedException {
        int breakAfterNulls = waitTimeForRecordsAfterNulls();
        return consumeDmlRecordsByTopic(numberDmlRecords, breakAfterNulls, recordConsumer, true);
    }

    /**
     * Try to consume the specified number of records from the connector, calling the given function for each, and return the
     * actual number of Dml records that were consumed.
     *
     * For slower connectors it is possible to receive no records from the connector at most 3 times in a row
     * until the waiting is terminated.  Additionally, while this method will consume and append transaction metadata
     * topic records to the consumer, the returned value only considers Dml records.
     *
     * @param numberOfRecords the number of Dml records that should be consumed
     * @param breakAfterNulls the number of allowed run when no records are consumed
     * @param recordConsumer the function that should be called for each consumed record
     * @param assertRecords true if records serialization should be verified
     * @return the actual number of Dml records that were consumed
     * @throws InterruptedException if the thread was interrupted while waiting for a record to be returned
     */
    protected int consumeDmlRecordsByTopic(int numberOfRecords, int breakAfterNulls, Consumer<SourceRecord> recordConsumer, boolean assertRecords)
            throws InterruptedException {
        int recordsConsumed = 0;
        int nullReturn = 0;
        Set<String> endTransactions = new LinkedHashSet<>();
        while (recordsConsumed < numberOfRecords) {
            SourceRecord record = consumedLines.poll(pollTimeoutInMs, TimeUnit.MILLISECONDS);
            if (record != null) {
                nullReturn = 0;
                final Struct value = (Struct) record.value();
                if (isTransactionRecord(record)) {
                    final String status = value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_STATUS_KEY);
                    if (status.equals(TransactionStatus.BEGIN.name())) {
                        endTransactions.add(getTxId(value));
                    }
                    else {
                        endTransactions.remove(getTxId(value));
                    }
                }
                else {
                    final String txId = value.getStruct("source").getInt64("txId").toString();
                    assertThat(endTransactions.contains(txId)).as("DML record txId " + txId + " not in open transaction set").isTrue();
                    ++recordsConsumed;
                }
                if (recordConsumer != null) {
                    recordConsumer.accept(record);
                }
                if (Testing.Debug.isEnabled()) {
                    Testing.debug("Consumed record " + recordsConsumed + " / " + numberOfRecords + " ("
                            + (numberOfRecords - recordsConsumed) + " more), " + endTransactions.size() + " active transactions");
                    debug(record);
                }
                else if (Testing.Print.isEnabled()) {
                    Testing.print("Consumed record " + recordsConsumed + " / " + numberOfRecords + " ("
                            + (numberOfRecords - recordsConsumed) + " more), " + endTransactions.size() + " active transactions");
                    print(record);
                }
                if (assertRecords) {
                    VerifyRecord.isValid(record);
                }
            }
            else {
                if (++nullReturn >= breakAfterNulls) {
                    return recordsConsumed;
                }
            }
        }

        while (!endTransactions.isEmpty()) {
            SourceRecord record = consumedLines.poll(pollTimeoutInMs, TimeUnit.MILLISECONDS);
            if (record != null) {
                nullReturn = 0;
                final Struct value = (Struct) record.value();
                if (isTransactionRecord(record)) {
                    final String status = value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_STATUS_KEY);
                    if (status.equals(TransactionStatus.END.name())) {
                        endTransactions.remove(getTxId(value));
                    }
                    else {
                        endTransactions.add(getTxId(value));
                    }
                }
                else {
                    final String txId = value.getStruct("source").getInt64("txId").toString();
                    assertThat(endTransactions.contains(txId)).as("DML record txId " + txId + " not in open transaction set").isTrue();
                    ++recordsConsumed;
                }
                if (recordConsumer != null) {
                    recordConsumer.accept(record);
                }
                if (Testing.Debug.isEnabled()) {
                    Testing.debug("Consumed record " + recordsConsumed + " / " + numberOfRecords + " ("
                            + (numberOfRecords - recordsConsumed) + " more), " + endTransactions.size() + " active transactions");
                    debug(record);
                }
                else if (Testing.Print.isEnabled()) {
                    Testing.print("Consumed record " + recordsConsumed + " / " + numberOfRecords + " ("
                            + (numberOfRecords - recordsConsumed) + " more), " + endTransactions.size() + " active transactions");
                    print(record);
                }
                if (assertRecords) {
                    VerifyRecord.isValid(record);
                }
            }
            else {
                if (++nullReturn >= breakAfterNulls) {
                    return recordsConsumed;
                }
            }
        }
        return recordsConsumed;
    }

    protected boolean isTransactionRecord(SourceRecord record) {
        return record != null
                && record.topic().endsWith(".transaction")
                && record.keySchema().name().equals("io.debezium.connector.common.TransactionMetadataKey");
    }

    protected String getTxId(Struct value) {
        return value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_ID_KEY);
    }

    protected class SourceRecords {
        private final List<SourceRecord> records = new ArrayList<>();
        private final Map<String, List<SourceRecord>> recordsByTopic = new HashMap<>();
        private final Map<String, List<SourceRecord>> ddlRecordsByDbName = new HashMap<>();

        public void add(SourceRecord record) {
            records.add(record);
            recordsByTopic.computeIfAbsent(record.topic(), (topicName) -> new ArrayList<SourceRecord>()).add(record);
            String dbName = getAffectedDatabase(record);
            if (dbName != null) {
                ddlRecordsByDbName.computeIfAbsent(dbName, key -> new ArrayList<>()).add(record);
            }
        }

        protected String getAffectedDatabase(SourceRecord record) {
            Struct value = (Struct) record.value();
            if (value != null) {
                Field dbField = value.schema().field(HistoryRecord.Fields.DATABASE_NAME);
                if (dbField != null) {
                    return value.getString(dbField.name());
                }
            }
            return null;
        }

        /**
         * Get the DDL events for the named database.
         *
         * @param dbName the name of the database; may not be null
         * @return the DDL-related events; never null but possibly empty
         */
        public List<SourceRecord> ddlRecordsForDatabase(String dbName) {
            return ddlRecordsByDbName.get(dbName);
        }

        /**
         * Get the names of the databases that were affected by the DDL statements.
         *
         * @return the set of database names; never null but possibly empty
         */
        public Set<String> databaseNames() {
            return ddlRecordsByDbName.keySet();
        }

        /**
         * Get the records on the given topic.
         *
         * @param topicName the name of the topic.
         * @return the records for the topic; possibly null if there were no records produced on the topic
         */
        public List<SourceRecord> recordsForTopic(String topicName) {
            return recordsByTopic.get(topicName);
        }

        /**
         * Get the set of topics for which records were received.
         *
         * @return the names of the topics; never null
         */
        public Set<String> topics() {
            return recordsByTopic.keySet();
        }

        public void forEachInTopic(String topic, Consumer<SourceRecord> consumer) {
            recordsForTopic(topic).forEach(consumer);
        }

        public void forEach(Consumer<SourceRecord> consumer) {
            records.forEach(consumer);
        }

        public List<SourceRecord> allRecordsInOrder() {
            return Collections.unmodifiableList(records);
        }

        public void print() {
            Testing.print("" + topics().size() + " topics: " + topics());
            recordsByTopic.forEach((k, v) -> {
                Testing.print(" - topic:'" + k + "'; # of events = " + v.size());
            });
            Testing.print("Records:");
            records.forEach(AbstractConnectorTest.this::print);
        }
    }

    /**
     * Try to consume all of the messages that have already been returned by the connector.
     *
     * @param recordConsumer the function that should be called with each consumed record
     * @return the number of records that were consumed
     */
    protected int consumeAvailableRecords(Consumer<SourceRecord> recordConsumer) {
        List<SourceRecord> records = new LinkedList<>();
        consumedLines.drainTo(records);
        if (recordConsumer != null) {
            records.forEach(recordConsumer);
        }
        return records.size();
    }

    /**
     * Wait for a maximum amount of time until the first record is available.
     *
     * @param timeout the maximum amount of time to wait; must not be negative
     * @param unit the time unit for {@code timeout}
     * @return {@code true} if records are available, or {@code false} if the timeout occurred and no records are available
     */
    protected boolean waitForAvailableRecords(long timeout, TimeUnit unit) {
        assertThat(timeout).isNotNegative();
        assertThat(unit).isNotNull();
        try {
            Awaitility.await()
                    .alias("Records were not available on time")
                    .pollInterval(timeout < 10
                            ? unit.toChronoUnit().getDuration().dividedBy(10)
                            : unit.toChronoUnit().getDuration())
                    .atMost(timeout, unit)
                    .until(() -> !consumedLines.isEmpty());
        }
        catch (ConditionTimeoutException ignore) {
            // IGNORE
        }
        return !consumedLines.isEmpty();
    }

    /**
     * Wait for a maximum amount of time until the first record is available.
     */
    protected boolean waitForAvailableRecords() {
        return waitForAvailableRecords(waitTimeForRecords() * 30L, TimeUnit.SECONDS);
    }

    /**
     * Disable record validation using Avro converter.
     */
    protected void skipAvroValidation() {
        skipAvroValidation = true;
    }

    /**
     * Assert that the connector is currently running.
     */
    protected void assertConnectorIsRunning() {
        assertThat(isEngineRunning.get()).isTrue();
    }

    /**
     * Assert that the connector is NOT currently running.
     */
    protected void assertConnectorNotRunning() {
        assertThat(engine != null && isEngineRunning.get()).isFalse();
    }

    /**
     * Assert that there are no records to consume.
     */
    protected void assertNoRecordsToConsume() {
        try {
            assertThat(consumedLines.isEmpty()).isTrue();
        }
        catch (org.opentest4j.AssertionFailedError e) {
            System.out.println("---Assert Expected No Records, Found These---");
            consumedLines.forEach(System.out::println);
            throw e;
        }
    }

    /**
     * Assert that there are only transaction topic records to be consumed.
     */
    protected void assertOnlyTransactionRecordsToConsume() {
        consumedLines.iterator().forEachRemaining(r -> assertThat(isTransactionRecord(r)).isTrue());
    }

    protected void assertKey(SourceRecord record, String pkField, int pk) {
        VerifyRecord.hasValidKey(record, pkField, pk);
    }

    protected void assertInsert(SourceRecord record, String pkField, int pk) {
        VerifyRecord.isValidInsert(record, pkField, pk);
    }

    protected void assertUpdate(SourceRecord record, String pkField, int pk) {
        VerifyRecord.isValidUpdate(record, pkField, pk);
    }

    protected void assertDelete(SourceRecord record, String pkField, int pk) {
        VerifyRecord.isValidDelete(record, pkField, pk);
    }

    protected void assertSourceQuery(SourceRecord record, String query) {
        VerifyRecord.hasValidSourceQuery(record, query);
    }

    protected void assertHasNoSourceQuery(SourceRecord record) {
        VerifyRecord.hasNoSourceQuery(record);
    }

    protected void assertTombstone(SourceRecord record, String pkField, int pk) {
        VerifyRecord.isValidTombstone(record, pkField, pk);
    }

    protected void assertTombstone(SourceRecord record) {
        VerifyRecord.isValidTombstone(record);
    }

    protected void assertOffset(SourceRecord record, Map<String, ?> expectedOffset) {
        Map<String, ?> offset = record.sourceOffset();
        assertThat(offset).isEqualTo(expectedOffset);
    }

    protected void assertOffset(SourceRecord record, String offsetField, Object expectedValue) {
        Map<String, ?> offset = record.sourceOffset();
        Object value = offset.get(offsetField);
        assertSameValue(value, expectedValue);
    }

    protected void assertValueField(SourceRecord record, String fieldPath, Object expectedValue) {
        VerifyRecord.assertValueField(record, fieldPath, expectedValue);
    }

    private void assertSameValue(Object actual, Object expected) {
        VerifyRecord.assertSameValue(actual, expected);
    }

    /**
     * Assert that the supplied {@link Struct} is {@link Struct#validate() valid} and its {@link Struct#schema() schema}
     * matches that of the supplied {@code schema}.
     *
     * @param value the value with a schema; may not be null
     */
    protected void assertSchemaMatchesStruct(SchemaAndValue value) {
        VerifyRecord.schemaMatchesStruct(value);
    }

    /**
     * Assert that the supplied {@link Struct} is {@link Struct#validate() valid} and its {@link Struct#schema() schema}
     * matches that of the supplied {@code schema}.
     *
     * @param struct the {@link Struct} to validate; may not be null
     * @param schema the expected schema of the {@link Struct}; may not be null
     */
    protected void assertSchemaMatchesStruct(Struct struct, Schema schema) {
        VerifyRecord.schemaMatchesStruct(struct, schema);
    }

    /**
     * Assert that there was no exception in engine that would cause its termination.
     */
    protected void assertEngineIsRunning() {
        assertThat(isEngineRunning.get()).as("Engine should not fail due to an exception").isTrue();
    }

    /**
     * Validate that a {@link SourceRecord}'s key and value can each be converted to a byte[] and then back to an equivalent
     * {@link SourceRecord}.
     *
     * @param record the record to validate; may not be null
     */
    protected void validate(SourceRecord record) {
        VerifyRecord.isValid(record);
    }

    protected void print(SourceRecord record) {
        VerifyRecord.print(record);
    }

    protected void debug(SourceRecord record) {
        VerifyRecord.debug(record);
    }

    protected void assertConfigurationErrors(Config config, io.debezium.config.Field field, int numErrors) {
        ConfigValue value = configValue(config, field.name());
        assertThat(value.errorMessages().size()).isEqualTo(numErrors);
    }

    protected void assertConfigurationErrors(Config config, io.debezium.config.Field field, int minErrorsInclusive,
                                             int maxErrorsInclusive) {
        ConfigValue value = configValue(config, field.name());
        assertThat(value.errorMessages().size()).isGreaterThanOrEqualTo(minErrorsInclusive);
        assertThat(value.errorMessages().size()).isLessThanOrEqualTo(maxErrorsInclusive);
    }

    protected void assertConfigurationErrors(Config config, io.debezium.config.Field field) {
        ConfigValue value = configValue(config, field.name());
        assertThat(value.errorMessages().size()).isGreaterThan(0);
    }

    protected void assertNoConfigurationErrors(Config config, io.debezium.config.Field... fields) {
        for (io.debezium.config.Field field : fields) {
            ConfigValue value = configValue(config, field.name());
            if (value != null) {
                if (!value.errorMessages().isEmpty()) {
                    fail("Error messages on field '" + field.name() + "': " + value.errorMessages());
                }
            }
        }
    }

    protected ConfigValue configValue(Config config, String fieldName) {
        return config.configValues().stream().filter(value -> value.name().equals(fieldName)).findFirst().orElse(null);
    }

    /**
     * Utility to read the last committed offset for the specified partition.
     *
     * @param config the configuration of the engine used to persist the offsets
     * @param partition the partition
     * @return the map of partitions to offsets; never null but possibly empty
     */
    protected <T> Map<String, Object> readLastCommittedOffset(Configuration config, Map<String, T> partition) {
        return readLastCommittedOffsets(config, Arrays.asList(partition)).get(partition);
    }

    /**
     * Utility to read the last committed offsets for the specified partitions.
     *
     * @param config the configuration of the engine used to persist the offsets
     * @param partitions the partitions
     * @return the map of partitions to offsets; never null but possibly empty
     */
    protected <T> Map<Map<String, T>, Map<String, Object>> readLastCommittedOffsets(Configuration config,
                                                                                    Collection<Map<String, T>> partitions) {
        config = config.edit().with(EmbeddedEngineConfig.ENGINE_NAME, "testing-connector")
                .with(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH)
                .with(EmbeddedEngineConfig.OFFSET_FLUSH_INTERVAL_MS, 0)
                .build();

        final String engineName = config.getString(EmbeddedEngineConfig.ENGINE_NAME);
        Map<String, String> internalConverterConfig = Collections.singletonMap("schemas.enable", "false");
        KafkaConnectConverterAdapter keyConverter = new KafkaConnectConverterAdapter(
                Configuration.from(internalConverterConfig).edit().with("class", "org.apache.kafka.connect.json.JsonConverter").build(), "class", true);
        KafkaConnectConverterAdapter valueConverter = new KafkaConnectConverterAdapter(
                Configuration.from(internalConverterConfig).edit().with("class", "org.apache.kafka.connect.json.JsonConverter").build(), "class", false);

        // Enrich config with the default values need for Worker config.
        // TODO Keep WorkerConfig for now, but it should be removed in the future and directly providing Debezium config should be enough.
        WorkerConfig workerConfig = new EmbeddedWorkerConfig(config.asMap());

        OffsetStore offsetStore = new KafkaFileOffsetProvider().create();
        offsetStore.configure(Configuration.from(workerConfig.originalsStrings()));
        offsetStore.start();
        try {
            final OffsetStorageReader offsetReader = new KafkaConnectOffsetStorageReaderAdapter((KafkaConnectStorageAdapter.OffsetBackingStore) offsetStore, engineName,
                    keyConverter.getDelegate(), valueConverter.getDelegate());
            return offsetReader.offsets(partitions);
        }
        finally {
            offsetStore.stop();
        }
    }

    protected void storeOffsets(Configuration config, Map<Map<String, ?>, Map<String, ?>> offsets) throws InterruptedException {
        config = config.edit().with(EmbeddedEngineConfig.ENGINE_NAME, "testing-connector")
                .with(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH)
                .with(EmbeddedEngineConfig.OFFSET_FLUSH_INTERVAL_MS, 0)
                .build();

        final String engineName = config.getString(EmbeddedEngineConfig.ENGINE_NAME);
        Map<String, String> internalConverterConfig = Collections.singletonMap("schemas.enable", "false");
        KafkaConnectConverterAdapter keyConverter = new KafkaConnectConverterAdapter(
                Configuration.from(internalConverterConfig).edit().with("class", "org.apache.kafka.connect.json.JsonConverter").build(), "class", true);
        KafkaConnectConverterAdapter valueConverter = new KafkaConnectConverterAdapter(
                Configuration.from(internalConverterConfig).edit().with("class", "org.apache.kafka.connect.json.JsonConverter").build(), "class", false);

        // Enrich config with the default values need for Worker config.
        // TODO Keep WorkerConfig for now, but it should be removed in the future and directly providing Debezium config should be enough.
        WorkerConfig workerConfig = new EmbeddedWorkerConfig(config.asMap());

        OffsetStore offsetStore = new KafkaFileOffsetProvider().create();
        offsetStore.configure(Configuration.from(workerConfig.originalsStrings()));
        offsetStore.start();

        var latch = new CountDownLatch(1);
        try {
            final OffsetStorageWriter offsetWriter = new KafkaConnectOffsetStorageWriterAdapter((KafkaConnectStorageAdapter.OffsetBackingStore) offsetStore, engineName,
                    keyConverter.getDelegate(), valueConverter.getDelegate());
            for (var partition : offsets.keySet()) {
                offsetWriter.offset(partition, offsets.get(partition));
            }
            offsetWriter.beginFlush(0, TimeUnit.NANOSECONDS);
            offsetWriter.doFlush((t, r) -> latch.countDown());
        }
        finally {
            latch.await(10, TimeUnit.SECONDS);
            offsetStore.stop();
        }
    }

    public void waitForEngineShutdown() {
        Awaitility.await()
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> !isEngineRunning.get());
    }

    @SuppressWarnings("unchecked")
    protected String assertBeginTransaction(SourceRecord record) {
        final Struct begin = (Struct) record.value();
        final Struct beginKey = (Struct) record.key();
        final Map<String, Object> offset = (Map<String, Object>) record.sourceOffset();

        assertThat(begin.getString("status")).isEqualTo("BEGIN");
        assertThat(begin.getInt64("event_count")).isNull();
        final String txId = begin.getString("id");
        assertThat(beginKey.getString("id")).isEqualTo(txId);

        assertThat(offset.get("transaction_id")).isEqualTo(txId);
        return txId;
    }

    @SuppressWarnings("unchecked")
    protected void assertEndTransaction(SourceRecord record, String expectedTxId, long expectedEventCount, Map<String, Number> expectedPerTableCount) {
        final Struct end = (Struct) record.value();
        final Struct endKey = (Struct) record.key();
        final Map<String, Object> offset = (Map<String, Object>) record.sourceOffset();

        assertThat(end.getString("status")).isEqualTo("END");
        assertThat(end.getString("id")).isEqualTo(expectedTxId);
        assertThat(end.getInt64("event_count")).isEqualTo(expectedEventCount);
        assertThat(endKey.getString("id")).isEqualTo(expectedTxId);

        assertThat(end.getArray("data_collections").stream().map(x -> (Struct) x)
                .collect(Collectors.toMap(x -> x.getString("data_collection"), x -> x.getInt64("event_count"))))
                .isEqualTo(expectedPerTableCount.entrySet().stream().collect(Collectors.toMap(x -> x.getKey(), x -> x.getValue().longValue())));
        assertThat(offset.get("transaction_id")).isEqualTo(expectedTxId);
    }

    @SuppressWarnings("unchecked")
    protected void assertRecordTransactionMetadata(SourceRecord record, String expectedTxId, long expectedTotalOrder, long expectedCollectionOrder) {
        final Struct change = ((Struct) record.value()).getStruct("transaction");
        final Map<String, Object> offset = (Map<String, Object>) record.sourceOffset();

        assertThat(change.getString("id")).isEqualTo(expectedTxId);
        assertThat(change.getInt64("total_order")).isEqualTo(expectedTotalOrder);
        assertThat(change.getInt64("data_collection_order")).isEqualTo(expectedCollectionOrder);
        assertThat(offset.get("transaction_id")).isEqualTo(expectedTxId);
    }

    public static int waitTimeForEngine() {
        return Integer.parseInt(System.getProperty(TEST_PROPERTY_PREFIX + "engine.waittime", "5"));
    }

    public static int waitTimeForRecords() {
        return Integer.parseInt(System.getProperty(TEST_PROPERTY_PREFIX + "records.waittime", "2"));
    }

    public static int waitTimeForRecordsAfterNulls() {
        return Integer.parseInt(System.getProperty(TEST_PROPERTY_PREFIX + "records.waittime.after.nulls", "3"));
    }

    public static void waitForSnapshotToBeCompleted(String connector, String server) throws InterruptedException {
        waitForSnapshotEvent(connector, server, "SnapshotCompleted", null, null);
    }

    public static void waitForSnapshotToBeCompleted(String connector, String server, String task, String database) throws InterruptedException {
        waitForSnapshotEvent(connector, server, "SnapshotCompleted", task, database);
    }

    public static void waitForSnapshotWithCustomMetricsToBeCompleted(String connector, String server, Map<String, String> props) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> MetricsHelper.getSnapshotMetric(connector, server, props, "SnapshotCompleted"));
    }

    public static void waitForSnapshotWithCustomMetricsToBeCompleted(String connector, String server, String task, String database, Map<String, String> props) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> MetricsHelper.getSnapshotMetric(connector, server, task, database, props, "SnapshotCompleted"));
    }

    private static void waitForSnapshotEvent(String connector, String server, String event, String task, String database) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> MetricsHelper.getSnapshotMetric(connector, server, task, database, event));
    }

    public static void waitForStreamingRunning(String connector, String server) throws InterruptedException {
        waitForStreamingRunning(connector, server, getStreamingNamespace());
    }

    public static void waitForStreamingRunning(String connector, String server, String contextName) {
        waitForStreamingRunning(connector, server, contextName, null);
    }

    public static void waitForStreamingRunning(String connector, String server, String contextName, String task) {
        waitForStreamingRunning(connector, server, contextName, task, Duration.ofSeconds(waitTimeForRecords() * 30L));
    }

    public static void waitForStreamingRunning(String connector, String server, String contextName, String task, Duration timeout) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(timeout)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> isStreamingRunning(connector, server, contextName, task));
    }

    /**
     * Blocks until the CDC session is actually capturing changes.
     * <p>
     * {@code waitForStreamingRunning} only tells that the change event source coordinator has flipped the streaming
     * metrics to 'connected', which may happens before the streaming change event source has activated its CDC session.
     * Changes written to the logical log before the session captures those tables are never delivered, so inserting
     * right after {@code waitForStreamingRunning} may silently lose them.
     * <p>
     * Writing marker rows until one of them is streamed back is the only reliable way for a test to tell that the session
     * has become active.
     */
    public void waitForCaptureToBeActive(JdbcConnection connection, String tableName) throws SQLException {
        final int waitRounds = 10;
        boolean capturing = false;
        for (int i = 0; i < waitRounds; i++) {
            connection.execute(String.format("INSERT INTO %s VALUES('marker')", tableName));
            capturing = waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);
            if (capturing) {
                break;
            }
        }
        assertThat(capturing).as("CDC capture did not become active").isTrue();

        // Drain the markers, including any still in flight, so they cannot be taken for the changes under test.
        do {
            consumeAvailableRecords(record -> {
            });
        } while (waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS));
        assertNoRecordsToConsume();
    }

    public static void waitForStreamingWithCustomMetricsToStart(String connector, String server, Map<String, String> props) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> isStreamingRunning(connector, server, null, null, props));
    }

    public static void waitForStreamingWithCustomMetricsToStart(String connector, String server, String task, String database, Map<String, String> props) {
        Awaitility.await()
                .alias("Streaming was not started on time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .ignoreException(InstanceNotFoundException.class)
                .until(() -> isStreamingRunning(connector, server, task, database, props));
    }

    public static void waitForConnectorShutdown(String connector, String server) {
        Awaitility.await()
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .atMost(waitTimeForRecords() * 30L, TimeUnit.SECONDS)
                .until(() -> !isStreamingRunning(connector, server));
    }

    public static boolean isStreamingRunning(String connector, String server) {
        return isStreamingRunning(connector, server, getStreamingNamespace(), null);
    }

    public static boolean isStreamingRunning(String connector, String server, String contextName) {
        return isStreamingRunning(connector, server, contextName, null);
    }

    public static boolean isStreamingRunning(String connector, String server, String contextName, String task) {
        final MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();

        try {
            ObjectName streamingMetricsObjectName = task != null
                    ? MetricsHelper.getStreamingMetricsObjectName(connector, server, contextName, task)
                    : MetricsHelper.getStreamingMetricsObjectName(connector, server, contextName);
            return (boolean) mbeanServer.getAttribute(streamingMetricsObjectName, "Connected");
        }
        catch (JMException ignored) {
        }
        return false;
    }

    public static boolean isStreamingRunning(String connector, String server, String task, String database, Map<String, String> props) {
        final MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();

        try {
            ObjectName streamingMetricsObjectName = MetricsHelper.getStreamingMetricsObjectName(connector, server, task, null, props);
            return (boolean) mbeanServer.getAttribute(streamingMetricsObjectName, "Connected");
        }
        catch (JMException ignored) {
        }
        return false;
    }

    protected static String getStreamingNamespace() {
        return MetricsHelper.getStreamingNamespace();
    }

    public String getTestDatabaseName() {
        return "";
    }

    protected Path getOffsetStorePath() {
        return Testing.Files.createTestingPath("file-connector-offsets.txt").toAbsolutePath();
    }

}
