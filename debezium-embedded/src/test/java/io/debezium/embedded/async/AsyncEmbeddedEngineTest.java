/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import static io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.storedOffset;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.file.FileStreamSourceConnector;
import org.apache.kafka.connect.runtime.ConnectorConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.simple.SimpleSourceConnector;
import io.debezium.doc.FixFor;
import io.debezium.embedded.AbstractConnectorTest;
import io.debezium.embedded.Connect;
import io.debezium.embedded.DebeziumEngineTestUtils;
import io.debezium.embedded.EmbeddedEngineChangeEvent;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.EmbeddedEngineHeader;
import io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.OffsetTrackingTask;
import io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.RecordingCommitParticipant;
import io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.RecordingTransactionalCommitParticipant;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.StopEngineException;
import io.debezium.engine.format.Json;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.storage.kafka.offset.FailureEmulatingOffsetBackingStore;
import io.debezium.storage.kafka.offset.KafkaFailureEmulatingOffsetStoreProvider;
import io.debezium.storage.kafka.offset.TransactionalFileOffsetStoreProvider;
import io.debezium.util.LoggingContext;
import io.debezium.util.Testing;

import ch.qos.logback.classic.Level;

/**
 * Tests for {@link AsyncEmbeddedEngine} implementation of {@link DebeziumEngine}.
 *
 * @author vjuranek
 */
public class AsyncEmbeddedEngineTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(AsyncEmbeddedEngineTest.class);

    private static final int NUMBER_OF_LINES = 1000;
    protected static final Path OFFSET_STORE_PATH = Testing.Files.createTestingPath("file-connector-offsets.txt").toAbsolutePath();
    private static final Path TEST_FILE_PATH = Testing.Files.createTestingPath("file-connector-input.txt").toAbsolutePath();

    protected static final AtomicBoolean isEngineRunning = new AtomicBoolean(false);
    protected static final AtomicInteger runningTasks = new AtomicInteger(0);
    protected DebeziumEngine<SourceRecord> engine;
    protected ExecutorService engineExecSrv = Executors.newFixedThreadPool(1);

    private File inputFile;
    private int linesAdded;

    @BeforeEach
    void beforeEach() throws Exception {
        linesAdded = 0;
        Testing.Files.delete(TEST_FILE_PATH);
        Testing.Files.delete(OFFSET_STORE_PATH);
        inputFile = Testing.Files.createTestingFile(TEST_FILE_PATH);
        isEngineRunning.set(false);
        runningTasks.set(0);
    }

    @Test
    void testEngineBasicLifecycle() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        appendLinesToSource(NUMBER_OF_LINES);

        CountDownLatch snapshotLatch = new CountDownLatch(1);
        CountDownLatch allLatch = new CountDownLatch(6);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    assertThat(records.size()).isGreaterThanOrEqualTo(NUMBER_OF_LINES);
                    Integer groupCount = records.size() / NUMBER_OF_LINES;

                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                    }

                    committer.markBatchFinished();
                    snapshotLatch.countDown();
                    for (int i = 0; i < groupCount; i++) {
                        allLatch.countDown();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        snapshotLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(snapshotLatch.getCount()).isEqualTo(0);

        for (int i = 0; i < 5; i++) {
            // Add a few more lines, and then verify they are consumed ...
            appendLinesToSource(NUMBER_OF_LINES);
            Thread.sleep(10);
        }
        allLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(allLatch.getCount()).isEqualTo(0);

        stopEngine();
    }

    @Test
    void testRunMultipleTasks() throws Exception {

        final int NUMBER_OF_TASKS = 5;
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), String.valueOf(NUMBER_OF_TASKS));
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.MultiTaskSimpleSourceConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);

        final AtomicInteger recordsRead = new AtomicInteger(0);
        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .notifying((records, committer) -> {
                    for (SourceRecord record : records) {
                        recordsRead.incrementAndGet();
                        committer.markProcessed(record);
                    }
                })
                .using(this.getClass().getClassLoader())
                .build();

        ExecutorService exec = Executors.newFixedThreadPool(1);
        exec.execute(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        Awaitility.await()
                .alias("Haven't read all the records in time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> recordsRead.get() == NUMBER_OF_TASKS * SimpleSourceConnector.DEFAULT_BATCH_COUNT);

        stopEngine();
    }

    @Test
    @FixFor("debezium/dbz#1201")
    void testTaskConfigurationIsLoggedWithMaskedPasswords() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AsyncEmbeddedEngine.class);
        logInterceptor.setLoggerLevel(AsyncEmbeddedEngine.class, Level.DEBUG);

        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), SimpleSourceConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.setProperty("database.password", "this-should-be-masked");

        final AtomicInteger recordsRead = new AtomicInteger(0);
        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .notifying((records, committer) -> {
                    for (SourceRecord record : records) {
                        recordsRead.incrementAndGet();
                        committer.markProcessed(record);
                    }
                })
                .using(this.getClass().getClassLoader())
                .build();

        ExecutorService exec = Executors.newFixedThreadPool(1);
        exec.execute(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        Awaitility.await()
                .alias("Haven't read the record in time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> recordsRead.get() >= 1);

        stopEngine();

        // The task configuration is logged at DEBUG level with passwords masked
        assertThat(logInterceptor.containsMessage("Config #0")).isTrue();
        assertThat(logInterceptor.containsMessage("this-should-be-masked")).isFalse();
    }

    @Test
    void testTasksAreStoppedIfSomeFailsToStart() {
        final int NUMBER_OF_TASKS = 10;
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), String.valueOf(NUMBER_OF_TASKS));
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.AlmostRandomlyFailingDuringStartConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.put(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS, "10");

        final AtomicInteger recordsRead = new AtomicInteger(0);
        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                })
                .using(this.getClass().getClassLoader())
                .build();

        ExecutorService exec = Executors.newFixedThreadPool(1);
        exec.execute(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        // At least some tasks should start.
        Awaitility.await()
                .alias("At least some tasks haven't stared on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> runningTasks.get() > 0);

        // Once some tasks failed to start, all started tasks should be stopped.
        Awaitility.await()
                .alias("Tasks haven't been stopped on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                // if task fails to start, we don't call task callback, and we call stop for all tasks no matter if they started successfully or not
                // therefore it is possible that number of running tasks become negative
                .until(() -> runningTasks.get() <= 0);

        // As some of the tasks failed, engine should be stopped automatically.
        waitForEngineToStop();
    }

    @Test
    void testHeaderConverter() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("transforms", "header");
        props.setProperty("transforms.header.type", "io.debezium.embedded.async.FixedValueHeader");

        appendLinesToSource(1);
        CountDownLatch recordsLatch = new CountDownLatch(1); // 1 count down for headers

        DebeziumEngine.Builder<EmbeddedEngineChangeEvent> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>(
                KeyValueHeaderChangeEventFormat.of(Json.class, Json.class, Json.class));
        DebeziumEngine<EmbeddedEngineChangeEvent> embeddedEngine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    for (EmbeddedEngineChangeEvent r : records) {
                        committer.markProcessed(r);
                        assertThat(r.headers().size()).isEqualTo(1);
                        assertThat(
                                ((EmbeddedEngineHeader) r.headers().get(0)).getValue()).isEqualTo("{\"schema\":{\"type\":\"int32\",\"optional\":false},\"payload\":2}");
                    }
                    committer.markBatchFinished();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            embeddedEngine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        embeddedEngine.close();
    }

    @Test
    void testCompletionCallbackCalledUponSuccess() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        appendLinesToSource(NUMBER_OF_LINES);

        CountDownLatch recordsLatch = new CountDownLatch(2); // 2 count down - one for snapshot batch, one for streaming batch
        CountDownLatch callbackLatch = new CountDownLatch(1);
        AtomicInteger recordsSent = new AtomicInteger();

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .using((success, message, error) -> {
                    if (success && error == null) {
                        callbackLatch.countDown();
                    }
                })
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                        recordsSent.getAndIncrement();
                    }
                    committer.markBatchFinished();
                    recordsLatch.countDown();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        // Add a few more lines, and then verify they are consumed ...
        appendLinesToSource(NUMBER_OF_LINES);
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsSent.get()).isEqualTo(NUMBER_OF_LINES * 2);

        stopEngine();
        callbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(callbackLatch.getCount()).isEqualTo(0);
    }

    @Test
    void testCompletionCallbackCalledUponFailure() throws Exception {
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.InterruptedConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.put(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS, "10");

        CountDownLatch callbackLatch = new CountDownLatch(1);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .using((success, message, error) -> {
                    // Original exception is wrapped into ExecutionException, so we need to call error.getCause() to get original exception.
                    if (!success && error instanceof InterruptedException) {
                        callbackLatch.countDown();
                    }
                })
                .notifying((records, committer) -> {
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        callbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(callbackLatch.getCount()).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-8414")
    void testErrorInConnectorCallbackDoesNotBlockShutdown() throws Exception {
        final Properties props = new Properties();
        props.put(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.put(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.put(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.put(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        appendLinesToSource(NUMBER_OF_LINES);
        AtomicInteger recordsSent = new AtomicInteger();
        CountDownLatch recordsLatch = new CountDownLatch(1);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback() {
                    @Override
                    public void connectorStopped() {
                        super.connectorStopped();
                        throw new RuntimeException("User connector callback exception, enjoy");
                    }
                })
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                        recordsSent.getAndIncrement();
                    }
                    committer.markBatchFinished();
                    recordsLatch.countDown();
                }).build();

        // Start engine and make sure it's running.
        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsSent.get()).isEqualTo(NUMBER_OF_LINES);

        // Stop engine in another thread to avoid blocking the main thread if it gets stuck.
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Executors.newSingleThreadExecutor().submit(() -> {
            try {
                engine.close();
                shutdownLatch.countDown();
            }
            catch (IOException e) {
                // pass
            }
        });

        // Assert that latch was counted down, i.e. closing the engine hasn't blocked forever.
        shutdownLatch.await(1, TimeUnit.SECONDS);
        assertThat(shutdownLatch.getCount()).isEqualTo(0);
    }

    @Test
    @FixFor("DBZ-2534")
    void testCannotStopWhileTasksAreStarting() throws Exception {
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), AsyncEmbeddedEngineTest.WaitInTaskStartConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.put(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS, "10");

        CountDownLatch taskStartingLatch = new CountDownLatch(1);
        CountDownLatch enginStopLatch = new CountDownLatch(1);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                })
                .build();
        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        WaitInTaskStartTask.taskStartingLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        Exception error = null;
        try {
            stopEngine();
        }
        catch (Exception e) {
            error = e;
        }
        assertThat(error).isNotNull();
        assertThat(error).isInstanceOf(IllegalStateException.class);
        assertThat(error.getMessage())
                .isEqualTo("Cannot stop engine while tasks are starting, this may lead to leaked resource. Wait for the tasks to be fully started.");

        WaitInTaskStartTask.continueLatch.countDown();
        waitForTasksToStart(1);
        stopEngine();
    }

    @Test
    void testCannotStopAlreadyStoppedEngine() throws Exception {
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.NoOpConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.put(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS, "10");

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                })
                .build();
        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForTasksToStart(1);

        stopEngine();
        waitForEngineToStop();

        Exception error = null;
        try {
            stopEngine();
        }
        catch (Exception e) {
            error = e;
        }
        assertThat(error).isNotNull();
        assertThat(error).isInstanceOf(IllegalStateException.class);
        assertThat(error.getMessage()).isEqualTo("Engine has been already shut down.");
    }

    @Test
    void testTaskIsStoppedEvenWhenConsumerIsBlockedDuringShutdown() throws Exception {
        final Properties props = new Properties();

        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, DebeziumAsyncEngineTestUtils.StopTrackingConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());

        // short timeout so the engine gives up on the starved stop callable quickly
        props.setProperty(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS.name(), "1000");

        DebeziumAsyncEngineTestUtils.StopTrackingTask.stopInvoked.set(false);

        final ReentrantLock blockedSink = new ReentrantLock();

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();

        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    blockedSink.lock();
                    blockedSink.unlock();
                }).build();

        blockedSink.lock();

        try {
            engineExecSrv.submit(() -> {
                LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
                engine.run();
            });

            // the engine must be blocked
            Awaitility.await()
                    .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                    .until(blockedSink::hasQueuedThreads);

            engine.close();

            assertThat(isEngineRunning.get()).isFalse();
            assertThat(runningTasks.get()).isEqualTo(0);
            assertThat(DebeziumAsyncEngineTestUtils.StopTrackingTask.stopInvoked.get()).isTrue();
        }
        finally {
            blockedSink.unlock();
        }
    }

    @Test
    void testTaskIsStoppedOnlyAfterProcessedOffsetsAreStored() throws Exception {
        final Properties props = new Properties();

        props.setProperty(SimpleSourceConnector.BATCH_COUNT, "1");
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(SimpleSourceConnector.RECORD_COUNT_PER_BATCH, "2");
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, DebeziumAsyncEngineTestUtils.OffsetTrackingConnector.class.getName());

        OffsetTrackingTask.stopInvoked.set(false);

        final ReentrantLock busySink = new ReentrantLock();

        engine = new AsyncEmbeddedEngine.AsyncEngineBuilder<SourceRecord>()
                .using(props)
                .notifying((records, committer) -> {
                    committer.markProcessed(records.get(0));

                    // still busy with the batch while the engine is closing
                    busySink.lock();
                    busySink.unlock();
                    committer.markProcessed(records.get(1));
                }).build();

        final CompletableFuture<Void> closing;
        busySink.lock();
        try {
            engineExecSrv.submit(engine);

            Awaitility.await()
                    .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                    .until(busySink::hasQueuedThreads);

            closing = CompletableFuture.runAsync(this::stopEngine);

            // the task must not be stopped while its batch is still being processed
            Awaitility.await()
                    .during(1, TimeUnit.SECONDS)
                    .atMost(2, TimeUnit.SECONDS)
                    .until(() -> !OffsetTrackingTask.stopInvoked.get());
        }
        finally {
            busySink.unlock();
        }
        closing.get(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        // the task was stopped only after the batch, so every processed offset is stored
        assertThat(OffsetTrackingTask.stopInvoked.get()).isTrue();
        assertThat(OffsetTrackingTask.processedOffset.get()).isEqualTo(OffsetTrackingTask.storedOffset.get());
    }

    @Test
    void testExecuteSmt() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("predicates", "filter");
        props.setProperty("predicates.filter.type", DebeziumEngineTestUtils.FilterPredicate.class.getName());
        props.setProperty("transforms", "filter, router");
        props.setProperty("transforms.filter.type", "io.debezium.embedded.DebeziumEngineTestUtils$FilterTransform");
        props.setProperty("transforms.filter.predicate", "filter");
        props.setProperty("transforms.router.type", "org.apache.kafka.connect.transforms.RegexRouter");
        props.setProperty("transforms.router.regex", "(.*)");
        props.setProperty("transforms.router.replacement", "routing_smt_$1");

        appendLinesToSource(NUMBER_OF_LINES);

        CountDownLatch snapshotLatch = new CountDownLatch(1);
        // We have only 5 groups as the first one is filtered out (first records is filtered out and therefore group not counted)
        CountDownLatch allLatch = new CountDownLatch(5);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    // The first event is filtered out.
                    assertThat(records.size()).isGreaterThanOrEqualTo(NUMBER_OF_LINES - 1);

                    records.forEach(r -> assertThat(r.topic()).isEqualTo("routing_smt_testTopic"));
                    Integer groupCount = records.size() / NUMBER_OF_LINES;

                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                    }

                    committer.markBatchFinished();
                    snapshotLatch.countDown();
                    for (int i = 0; i < groupCount; i++) {
                        allLatch.countDown();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        snapshotLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(snapshotLatch.getCount()).isEqualTo(0);

        for (int i = 0; i < 5; i++) {
            // Add a few more lines, and then verify they are consumed ...
            appendLinesToSource(NUMBER_OF_LINES);
            Thread.sleep(10);
        }
        allLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(allLatch.getCount()).isEqualTo(0);

        stopEngine();
    }

    @Test
    @FixFor("DBZ-8106")
    void testCloseSmt() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("transforms", "close");
        props.setProperty("transforms.close.type", "io.debezium.embedded.async.AsyncEmbeddedEngineTest$CloseTestTransform");

        CountDownLatch callbackLatch = new CountDownLatch(1);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .using((success, message, error) -> {
                    if (success) {
                        callbackLatch.countDown();
                    }
                })
                .notifying((records, committer) -> {
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        callbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        stopEngine();

        assertThat(CloseTestTransform.wasClosed).isTrue();
    }

    @Test
    void testPollingIsRetriedUponFailure() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, SimpleSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(SimpleSourceConnector.RETRIABLE_ERROR_ON, "5, 7");

        CountDownLatch recordsLatch = new CountDownLatch(SimpleSourceConnector.DEFAULT_BATCH_COUNT);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    assertThat(records.size()).isEqualTo(SimpleSourceConnector.DEFAULT_RECORD_COUNT_PER_BATCH);
                    committer.markProcessed(records.get(0));
                    committer.markBatchFinished();
                    recordsLatch.countDown();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isEqualTo(0);

        stopEngine();
    }

    @Test
    void testConnectorFailsIfMaxRetriesExceeded() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, SimpleSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(SimpleSourceConnector.RETRIABLE_ERROR_ON, "5, 7");
        props.setProperty(EmbeddedEngineConfig.ERRORS_MAX_RETRIES.name(), "1");

        CountDownLatch recordsLatch = new CountDownLatch(SimpleSourceConnector.DEFAULT_BATCH_COUNT);
        final LogInterceptor interceptor = new LogInterceptor(AsyncEmbeddedEngine.class);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    assertThat(records.size()).isEqualTo(SimpleSourceConnector.DEFAULT_RECORD_COUNT_PER_BATCH);
                    committer.markProcessed(records.get(0));
                    committer.markBatchFinished();
                    recordsLatch.countDown();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        // Engine should fail on record 7 as we have only one retry.
        assertThat(recordsLatch.getCount()).isEqualTo(4);

        waitForEngineToStop();
        // Engine failed with an error.
        assertThat(interceptor.containsErrorMessage("Engine has failed with")).isTrue();
        // Engine was stopped without stop() begin explicitly called.
        assertThat(interceptor.containsMessage("Engine state has changed from 'POLLING_TASKS' to 'STOPPING'")).isTrue();
        // And engine was successfully stopped.
        assertThat(interceptor.containsMessage("Engine state has changed from 'STOPPING' to 'STOPPED'")).isTrue();
    }

    @Test
    void testEngineBasicLifecycleConsumerSequentially() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty(AsyncEngineConfig.RECORD_PROCESSING_ORDER.name(), "ORDERED");

        runEngineBasicLifecycleWithConsumer(props);
    }

    @Test
    void testEngineBasicLifecycleConsumerNonSequentially() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty(AsyncEngineConfig.RECORD_PROCESSING_ORDER.name(), "UNORDERED");

        runEngineBasicLifecycleWithConsumer(props);
    }

    @Test
    @FixFor("DBZ-7496")
    void testCompletionCallbackCalledAfterConnectorStop() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        appendLinesToSource(NUMBER_OF_LINES);

        CountDownLatch recordsLatch = new CountDownLatch(2); // 2 count down - one for snapshot batch, one for streaming batch
        CountDownLatch completionCallbackLatch = new CountDownLatch(1);
        AtomicInteger recordsSent = new AtomicInteger();
        AtomicBoolean connectorCallbackCalled = new AtomicBoolean(false);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using((success, message, error) -> {
                    if (success && error == null) {
                        assertThat(connectorCallbackCalled.get()).isTrue();
                        completionCallbackLatch.countDown();
                    }
                })
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                        recordsSent.getAndIncrement();
                    }
                    committer.markBatchFinished();
                    recordsLatch.countDown();
                })
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void taskStarted() {
                        runningTasks.incrementAndGet();
                    }

                    @Override
                    public void connectorStopped() {
                        connectorCallbackCalled.set(true);
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForTasksToStart(1);
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        LOGGER.info("Stopping engine");
        engine.close();
        // If assertThat(connectorCallbackCalled.get()).isTrue() in completion callback throws, we will time out here.
        completionCallbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(completionCallbackLatch.getCount()).isEqualTo(0);
        assertThat(connectorCallbackCalled.get()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testOffsetsCommittedCallbackIsCalledAfterTheOffsetsAreStored() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);

        final CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);
        final AtomicInteger commits = new AtomicInteger();
        final List<Integer> commitsDuringBatchFinished = new CopyOnWriteArrayList<>();
        final List<Boolean> offsetsStoredWhenCalled = new CopyOnWriteArrayList<>();
        final List<DebeziumEngine.CommittedOffsets> committed = new CopyOnWriteArrayList<>();
        final AtomicReference<SourceRecord> lastMarked = new AtomicReference<>();

        engine = new AsyncEmbeddedEngine.AsyncEngineBuilder<SourceRecord>()
                .using(offsetsCommittedProperties())
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                        lastMarked.set(r);
                        recordsLatch.countDown();
                    }
                    final int before = commits.get();
                    committer.markBatchFinished();
                    // With offset.flush.interval.ms=0 every batch commits, and the callback runs before markBatchFinished() returns.
                    commitsDuringBatchFinished.add(commits.get() - before);
                })
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void taskStarted() {
                        runningTasks.incrementAndGet();
                    }

                    @Override
                    public void offsetsCommitted(DebeziumEngine.CommittedOffsets commit) {
                        offsetsStoredWhenCalled.add(Files.exists(OFFSET_STORE_PATH));
                        committed.add(commit);
                        commits.incrementAndGet();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForTasksToStart(1);
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isZero();
        engine.close();

        assertThat(commitsDuringBatchFinished).isNotEmpty().containsOnly(1);
        assertThat(offsetsStoredWhenCalled).isNotEmpty().containsOnly(true);
        // The commits are numbered in order, and each one tells the offset it stored for the partition of the file.
        assertThat(committed).extracting(DebeziumEngine.CommittedOffsets::id)
                .containsExactlyElementsOf(LongStream.rangeClosed(1, committed.size()).boxed().toList());
        assertThat(committed).allSatisfy(commit -> assertThat(commit.offsets()).containsOnlyKeys(lastMarked.get().sourcePartition()));
        assertThat(committed.get(committed.size() - 1).offsets()).containsEntry(lastMarked.get().sourcePartition(),
                lastMarked.get().sourceOffset());
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testFailingOffsetsCommittedCallbackDoesNotFailTheCommit() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);

        final CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);
        final CountDownLatch completionLatch = new CountDownLatch(1);
        final AtomicInteger callbackCalls = new AtomicInteger();
        final AtomicBoolean completedSuccessfully = new AtomicBoolean(false);

        engine = new AsyncEmbeddedEngine.AsyncEngineBuilder<SourceRecord>()
                .using(offsetsCommittedProperties())
                .using((success, message, error) -> {
                    completedSuccessfully.set(success && error == null);
                    completionLatch.countDown();
                })
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                        recordsLatch.countDown();
                    }
                    committer.markBatchFinished();
                })
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void taskStarted() {
                        runningTasks.incrementAndGet();
                    }

                    @Override
                    public void offsetsCommitted(DebeziumEngine.CommittedOffsets commit) {
                        callbackCalls.incrementAndGet();
                        throw new IllegalStateException("Failure of the offsetsCommitted() callback");
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForTasksToStart(1);
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isZero();
        engine.close();
        completionLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        assertThat(callbackCalls.get()).isPositive();
        assertThat(completedSuccessfully.get()).isTrue();
        assertThat(OFFSET_STORE_PATH).exists();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testOffsetsCommittedCallbackTellsTheOffsetsOfAllTasksInTheOrderOfTheCommits() throws Exception {
        final int numberOfTasks = 3;
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), String.valueOf(numberOfTasks));
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.MultiPartitionSimpleSourceConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(SimpleSourceConnector.BATCH_COUNT, "5");

        final AtomicInteger recordsRead = new AtomicInteger();
        final List<DebeziumEngine.CommittedOffsets> commits = new CopyOnWriteArrayList<>();
        engine = new AsyncEmbeddedEngine.AsyncEngineBuilder<SourceRecord>()
                .using(props)
                .notifying((records, committer) -> {
                    for (SourceRecord record : records) {
                        committer.markProcessed(record);
                        recordsRead.incrementAndGet();
                    }
                    committer.markBatchFinished();
                })
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void offsetsCommitted(DebeziumEngine.CommittedOffsets commit) {
                        commits.add(commit);
                    }
                })
                .using(this.getClass().getClassLoader())
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        Awaitility.await()
                .alias("Haven't read all the records in time")
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> recordsRead.get() == numberOfTasks * 5 * SimpleSourceConnector.DEFAULT_RECORD_COUNT_PER_BATCH);
        stopEngine();

        // The tasks commit from their own threads, and the callback is called under the commit lock, so in the order of the commits.
        assertThat(commits).isNotEmpty().extracting(DebeziumEngine.CommittedOffsets::id)
                .containsExactlyElementsOf(LongStream.rangeClosed(1, commits.size()).boxed().toList());
        // Whichever task committed, the commits told the offsets that every task stored, up to the last record of each.
        final Map<Map<String, ?>, Map<String, ?>> lastStored = new HashMap<>();
        commits.forEach(commit -> lastStored.putAll(commit.offsets()));
        final Map<Map<String, ?>, Map<String, ?>> expected = new HashMap<>();
        for (int task = 1; task <= numberOfTasks; task++) {
            expected.put(Map.of("source", "task-" + task), Map.of("id", 5));
        }
        assertThat(lastStored).isEqualTo(expected);
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testCommitParticipantCheckpointIsStoredWithTheOffsetsAndRestoredAfterARestart() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        // The sink stores how many records it has written.
        final RecordingCommitParticipant sink = new RecordingCommitParticipant("sink", calls,
                id -> Optional.of(Map.of("written", (long) delivered.size())));
        runEngineWithParticipants(offsetsCommittedProperties(), calls, delivered, () -> delivered.size() == NUMBER_OF_LINES,
                sink, new RecordingCommitParticipant("other", calls, id -> Optional.empty()));

        // Each commit prepares the participants in order, stores the offsets, and tells the participants, then the callback.
        assertThat(calls).isNotEmpty().hasSize(5 * sink.commits.size());
        for (int i = 0; i < calls.size(); i += 5) {
            final long id = i / 5 + 1;
            assertThat(calls.subList(i, i + 5)).containsExactly("prepare sink " + id, "prepare other " + id,
                    "committed sink " + id, "committed other " + id, "callback " + id);
        }
        final SourceRecord last = delivered.get(delivered.size() - 1);
        final Map<String, ?> partition = last.sourcePartition();
        assertThat(sink.commits.get(sink.commits.size() - 1).offsets()).isEqualTo(Map.of(partition, last.sourceOffset()));
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", partition))
                .isEqualTo(Map.of("position", last.sourceOffset().get("position"), "__debezium.commit.sink.written", (long) NUMBER_OF_LINES));

        // After the restart, every record is dropped and the sink returns no checkpoint: the commits of the dropped records
        // store the checkpoint read at start with the new offsets.
        calls.clear();
        SwitchableDropTransform.reset(true);
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        props.setProperty("transforms", "drop");
        props.setProperty("transforms.drop.type", "io.debezium.embedded.async.AsyncEmbeddedEngineTest$SwitchableDropTransform");
        final RecordingCommitParticipant restarted = new RecordingCommitParticipant("sink", calls, id -> Optional.empty());
        final long endOfFile = Files.size(TEST_FILE_PATH);
        runEngineWithParticipants(props, calls, delivered, () -> restarted.commits.stream()
                .anyMatch(commit -> Map.of("position", endOfFile).equals(commit.offsets().get(partition))), restarted);

        assertThat(calls.get(0)).isEqualTo("restored sink");
        assertThat(restarted.restored).isEqualTo(Map.of(partition, Map.of("written", (long) NUMBER_OF_LINES)));
        // The connector resumed after the stored offset.
        assertThat(SwitchableDropTransform.applied.get()).isEqualTo(NUMBER_OF_LINES);
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", partition))
                .isEqualTo(Map.of("position", endOfFile, "__debezium.commit.sink.written", (long) NUMBER_OF_LINES));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testCommitIsAbortedWhenAParticipantFailsToPrepareOrTheFlushFails() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        // The first write of the offsets fails.
        props.setProperty(EmbeddedEngineConfig.OFFSET_STORAGE.name(), KafkaFailureEmulatingOffsetStoreProvider.NAME);
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        final AtomicBoolean failed = new AtomicBoolean();
        runEngineWithParticipants(props, calls, delivered, () -> delivered.size() == NUMBER_OF_LINES && calls.contains("callback 1"),
                new RecordingCommitParticipant("first", calls, id -> Optional.of(Map.of("commit", id))),
                new RecordingCommitParticipant("failing", calls, id -> {
                    if (failed.compareAndSet(false, true)) {
                        throw new IllegalStateException("Cannot prepare the commit");
                    }
                    return Optional.empty();
                }));

        // A failed prepare() aborts only the participants already prepared; a failed flush aborts all of them. The commit that
        // succeeds keeps the number of the failed ones.
        assertThat(calls).startsWith(
                "prepare first 1", "prepare failing 1", "aborted first 1",
                "prepare first 1", "prepare failing 1", "aborted first 1", "aborted failing 1",
                "prepare first 1", "prepare failing 1", "committed first 1", "committed failing 1", "callback 1");
        assertThat(FailureEmulatingOffsetBackingStore.counter.get()).isGreaterThan(1);
        // The offsets of the failed commits are stored by the next ones.
        final SourceRecord last = delivered.get(delivered.size() - 1);
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", last.sourcePartition()))
                .containsEntry("position", last.sourceOffset().get("position"))
                .containsKey("__debezium.commit.first.commit");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testTransactionalParticipantCommitsTheRecordsAndTheOffsetsTogether() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        props.setProperty(EmbeddedEngineConfig.OFFSET_STORAGE.name(), TransactionalFileOffsetStoreProvider.NAME);
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        final RecordingTransactionalCommitParticipant sink = new RecordingTransactionalCommitParticipant("sink", calls,
                id -> Optional.of(Map.of("commit", id)), (id, transaction) -> transaction.commit());
        final ObjectName metrics = new ObjectName("debezium.engine:type=engine-metrics,context=commits,engine=debezium-engine");
        final MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();
        runEngineWithParticipants(props, calls, delivered, sink::write, () -> sink.committedData.size() == NUMBER_OF_LINES
                && Long.valueOf(sink.commits.size()).equals(commitMetric(mbeanServer, metrics, "LastCommitId")), sink);

        // The metrics are registered only while the engine runs.
        assertThat(mbeanServer.isRegistered(metrics)).isFalse();
        // Each commit prepares the participant, writes the offsets in its transaction, commits it, and then tells the result.
        assertThat(calls).isNotEmpty().hasSize(5 * sink.commits.size());
        for (int i = 0; i < calls.size(); i += 5) {
            final long id = i / 5 + 1;
            assertThat(calls.subList(i, i + 5)).containsExactly("prepare sink " + id, "transaction sink " + id, "commit sink " + id,
                    "committed sink " + id, "callback " + id);
        }
        assertThat(sink.committedData).containsExactlyElementsOf(delivered);
        final SourceRecord last = delivered.get(delivered.size() - 1);
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", last.sourcePartition()))
                .isEqualTo(Map.of("position", last.sourceOffset().get("position"), "__debezium.commit.sink.commit", (long) sink.commits.size()));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testFailedTransactionalCommitStoresNoOffsetsAndStopsTheCommits() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        props.setProperty(EmbeddedEngineConfig.OFFSET_STORAGE.name(), TransactionalFileOffsetStoreProvider.NAME);
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        final RecordingTransactionalCommitParticipant sink = new RecordingTransactionalCommitParticipant("sink", calls,
                id -> Optional.empty(), (id, transaction) -> {
                    assertThat(transaction.hasOffsets()).isTrue();
                    throw new IllegalStateException("Cannot commit the transaction");
                });
        final Throwable failure = runEngineWithParticipants(props, calls, delivered, sink::write, () -> calls.contains("aborted sink 1"), sink);

        assertThat(failure).hasMessageContaining("The transaction of commit 1 failed").hasRootCauseMessage("Cannot commit the transaction");
        // The transaction is aborted with its records and offsets, and the engine makes no more commits, not even when it stops:
        // the records were marked as processed, and committing their offsets would skip them after a restart.
        assertThat(calls).containsExactly("prepare sink 1", "transaction sink 1", "commit sink 1", "aborted sink 1");
        assertThat(sink.committedData).isEmpty();
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", delivered.get(0).sourcePartition())).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testTransactionalCommitFailsWhenTheOffsetsAreNotWrittenWithinTheCommitTimeout() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        props.setProperty(EmbeddedEngineConfig.OFFSET_STORAGE.name(), TransactionalFileOffsetStoreProvider.NAME);
        props.setProperty(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS.name(), "1000");
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        final RecordingTransactionalCommitParticipant sink = new RecordingTransactionalCommitParticipant("sink", calls,
                id -> Optional.empty(), (id, transaction) -> transaction.commit()) {
            @Override
            public synchronized TransactionalFileOffsetStoreProvider.Transaction transaction(long commitId) {
                // The store never finishes writing the offsets in this transaction.
                final TransactionalFileOffsetStoreProvider.Transaction transaction = super.transaction(commitId);
                transaction.holdWrites();
                return transaction;
            }
        };
        final Throwable failure = runEngineWithParticipants(props, calls, delivered, sink::write, () -> calls.contains("aborted sink 1"), sink);

        assertThat(failure).hasMessageContaining("The transaction of commit 1 failed").hasRootCauseInstanceOf(TimeoutException.class);
        assertThat(calls).containsExactly("prepare sink 1", "transaction sink 1", "aborted sink 1");
        assertThat(sink.committedData).isEmpty();
        assertThat(storedOffset(OFFSET_STORE_PATH, "debezium-engine", delivered.get(0).sourcePartition())).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void testCommitMetricsCanBeTurnedOff() throws Exception {
        appendLinesToSource(NUMBER_OF_LINES);
        final Properties props = offsetsCommittedProperties();
        props.setProperty(AsyncEngineConfig.COMMIT_METRICS_ENABLED.name(), "false");
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<SourceRecord> delivered = new CopyOnWriteArrayList<>();
        final ObjectName metrics = new ObjectName("debezium.engine:type=engine-metrics,context=commits,engine=debezium-engine");
        final MBeanServer mbeanServer = ManagementFactory.getPlatformMBeanServer();
        final AtomicBoolean registered = new AtomicBoolean();
        runEngineWithParticipants(props, calls, delivered, () -> {
            registered.compareAndSet(false, mbeanServer.isRegistered(metrics));
            return delivered.size() == NUMBER_OF_LINES && calls.contains("callback 1");
        }, new RecordingCommitParticipant("sink", calls, id -> Optional.empty()));

        assertThat(registered.get()).isFalse();
    }

    private static Object commitMetric(MBeanServer mbeanServer, ObjectName metrics, String attribute) {
        try {
            return mbeanServer.isRegistered(metrics) ? mbeanServer.getAttribute(metrics, attribute) : null;
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void runEngineWithParticipants(Properties props, List<String> calls, List<SourceRecord> delivered, Supplier<Boolean> until,
                                           DebeziumEngine.CommitParticipant... participants)
            throws Exception {
        assertThat(runEngineWithParticipants(props, calls, delivered, record -> {
        }, until, participants)).isNull();
    }

    /**
     * Runs the engine until the condition holds, and stops it unless it stopped by itself.
     *
     * @return the failure the engine completed with, or {@code null}
     */
    private Throwable runEngineWithParticipants(Properties props, List<String> calls, List<SourceRecord> delivered, Consumer<SourceRecord> write,
                                                Supplier<Boolean> until, DebeziumEngine.CommitParticipant... participants)
            throws Exception {
        final AtomicBoolean completed = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        for (DebeziumEngine.CommitParticipant participant : participants) {
            builder.using(participant);
        }
        final DebeziumEngine<SourceRecord> testEngine = builder
                .using(props)
                .using(new TestEngineConnectorCallback() {
                    @Override
                    public void offsetsCommitted(DebeziumEngine.CommittedOffsets committed) {
                        calls.add("callback " + committed.id());
                    }
                })
                .using((success, message, error) -> {
                    failure.set(error);
                    completed.set(true);
                })
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        delivered.add(r);
                        write.accept(r);
                        committer.markProcessed(r);
                    }
                    committer.markBatchFinished();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            testEngine.run();
        });
        Awaitility.await().atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS).until(until::get);
        if (!completed.get()) {
            testEngine.close();
        }
        Awaitility.await().atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS).until(completed::get);
        return failure.get();
    }

    private Properties offsetsCommittedProperties() {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        return props;
    }

    @Test
    @FixFor("DBZ-8241")
    void testDefaultBuilderFactory() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class);

        // Make sure we use async. engine.
        assertThat(builder).isInstanceOf(AsyncEmbeddedEngine.AsyncEngineBuilder.class);

        // Verify that engine created by default builder factory works.
        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    assertThat(records.size()).isGreaterThanOrEqualTo(NUMBER_OF_LINES);
                    for (int i = 0; i < records.size(); i++) {
                        assertThat(records.get(i).value()).isInstanceOf(SourceRecord.class);
                        recordsLatch.countDown();
                    }
                    committer.markBatchFinished();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isEqualTo(0);

        engine.close();
    }

    @Test
    @FixFor("DBZ-8434")
    void testSmtReturnsNullToProcessor() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("transforms", "null");
        props.setProperty("transforms.null.type", "io.debezium.embedded.async.AsyncEmbeddedEngineTest$OddIsNullTransform");

        final int numRecords = NUMBER_OF_LINES / 2;
        CountDownLatch recordsLatch = new CountDownLatch(numRecords);
        AtomicBoolean receivedNull = new AtomicBoolean(false);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(record -> {
                    if (record == null) {
                        receivedNull.set(true);
                    }
                    else {
                        recordsLatch.countDown();
                    }
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        appendLinesToSource(numRecords * 2);

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        stopEngine();

        assertThat(recordsLatch.getCount()).isEqualTo(0);
        assertThat(receivedNull.get()).isFalse();
    }

    @Test
    @FixFor("DBZ-8434")
    void testSmtReturnsNullToProcessorAndConvertor() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("transforms", "null");
        props.setProperty("transforms.null.type", "io.debezium.embedded.async.AsyncEmbeddedEngineTest$OddIsNullTransform");

        final int numRecords = NUMBER_OF_LINES / 2;
        CountDownLatch recordsLatch = new CountDownLatch(numRecords);
        AtomicBoolean receivedNull = new AtomicBoolean(false);

        DebeziumEngine.Builder<EmbeddedEngineChangeEvent> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>(
                KeyValueHeaderChangeEventFormat.of(Json.class, Json.class, Json.class));
        DebeziumEngine<EmbeddedEngineChangeEvent> embeddedEngine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(record -> {
                    if (record == null) {
                        receivedNull.set(true);
                    }
                    else {
                        recordsLatch.countDown();
                    }
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            embeddedEngine.run();
        });
        appendLinesToSource(numRecords * 2);

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        embeddedEngine.close();

        assertThat(recordsLatch.getCount()).isEqualTo(0);
        assertThat(receivedNull.get()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2877")
    void testCommitsOffsetsOfRecordsDroppedByTransformationInBatch() throws Exception {
        assertRecordsDroppedByTransformationAreNotReadAgain(AsyncEmbeddedEngine.AsyncEngineBuilder::new, SourceRecord::value);
    }

    @Test
    @FixFor("debezium/dbz#2877")
    void testCommitsOffsetsOfRecordsDroppedByTransformationInConvertingBatch() throws Exception {
        this.<EmbeddedEngineChangeEvent> assertRecordsDroppedByTransformationAreNotReadAgain(
                () -> new AsyncEmbeddedEngine.AsyncEngineBuilder<>(KeyValueHeaderChangeEventFormat.of(Json.class, Json.class, Json.class)),
                record -> record.value());
    }

    /**
     * Runs the engine with a transformation that drops every record, restarts it without dropping, and verifies that only the records
     * added after the restart reach the handler. If the offsets of the dropped records were not committed, the engine would read them again.
     */
    private <R> void assertRecordsDroppedByTransformationAreNotReadAgain(Supplier<DebeziumEngine.Builder<R>> builders,
                                                                         Function<R, Object> value)
            throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        props.setProperty("transforms", "drop");
        props.setProperty("transforms.drop.type", "io.debezium.embedded.async.AsyncEmbeddedEngineTest$SwitchableDropTransform");

        final List<Object> delivered = new CopyOnWriteArrayList<>();

        // Every record is dropped, so the handler only receives empty batches
        SwitchableDropTransform.reset(true);
        appendLinesToSource(NUMBER_OF_LINES);
        final CountDownLatch allDropped = new CountDownLatch(1);
        runEngineUntil(builders.get(), props, delivered, value, allDropped,
                () -> SwitchableDropTransform.applied.get() >= NUMBER_OF_LINES);
        assertThat(delivered).isEmpty();

        // After the restart, the engine must resume after the dropped records
        SwitchableDropTransform.reset(false);
        appendLinesToSource(NUMBER_OF_LINES);
        final String lastLine = DebeziumEngineTestUtils.generateLine(2 * NUMBER_OF_LINES);
        final CountDownLatch lastLineDelivered = new CountDownLatch(1);
        runEngineUntil(builders.get(), props, delivered, value, lastLineDelivered,
                () -> delivered.stream().anyMatch(v -> String.valueOf(v).contains(lastLine)));
        assertThat(delivered).hasSize(NUMBER_OF_LINES);
        assertThat(String.valueOf(delivered.get(0))).contains(DebeziumEngineTestUtils.generateLine(NUMBER_OF_LINES + 1));
    }

    private <R> void runEngineUntil(DebeziumEngine.Builder<R> builder, Properties props, List<Object> delivered, Function<R, Object> value,
                                    CountDownLatch latch, Supplier<Boolean> condition)
            throws Exception {
        final DebeziumEngine<R> testEngine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    for (R r : records) {
                        delivered.add(value.apply(r));
                        committer.markProcessed(r);
                    }
                    committer.markBatchFinished();
                    if (condition.get()) {
                        latch.countDown();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            testEngine.run();
        });
        latch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(latch.getCount()).isEqualTo(0);

        testEngine.close();
        Awaitility.await().atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS).until(() -> !isEngineRunning.get());
    }

    @Test
    @FixFor("DBZ-8936")
    void testGracefullyShutDownUponStopEngineException() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES / 2);
        CountDownLatch shutDownLatch = new CountDownLatch(1);
        AtomicInteger recCount = new AtomicInteger(0);
        AtomicBoolean shutDownGracefully = new AtomicBoolean(false);

        DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(record -> {
                    recordsLatch.countDown();
                    if (recCount.incrementAndGet() == (NUMBER_OF_LINES / 2)) {
                        throw new StopEngineException("Stop in the middle of the test");
                    }
                })
                .using(new DebeziumEngine.CompletionCallback() {
                    @Override
                    public void handle(boolean success, String message, Throwable error) {
                        shutDownGracefully.set(success);
                        shutDownLatch.countDown();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isEqualTo(0);

        // Verify engine was shut down gracefully.
        shutDownLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(shutDownLatch.getCount()).isEqualTo(0);
        assertThat(shutDownGracefully.get()).isTrue();

        // Verify engine is already shut down.
        Exception expectedError = null;
        try {
            engine.close();
        }
        catch (Exception e) {
            expectedError = e;
        }
        assertThat(expectedError).isNotNull();
        assertThat(expectedError).isInstanceOf(IllegalStateException.class);
        assertThat(expectedError.getMessage()).isEqualTo("Engine has been already shut down.");
    }

    @Test
    @FixFor("DBZ-8936")
    void testOffsetIsCommittedUponStopEngineException() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);
        CountDownLatch shutDownLatch = new CountDownLatch(1);
        AtomicInteger recCount = new AtomicInteger(0);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(record -> {
                    recordsLatch.countDown();
                    if (recCount.incrementAndGet() == (NUMBER_OF_LINES / 2)) {
                        throw new StopEngineException("Stop in the middle of the test");
                    }
                })
                .using(new DebeziumEngine.CompletionCallback() {
                    @Override
                    public void handle(boolean success, String message, Throwable error) {
                        shutDownLatch.countDown();
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        shutDownLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(shutDownLatch.getCount()).isEqualTo(0);

        AtomicBoolean isFirstRecord = new AtomicBoolean(true);
        AtomicInteger firstValue = new AtomicInteger(0);
        // Recreate the engine.
        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine2 = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(record -> {
                    if (isFirstRecord.get()) {
                        isFirstRecord.set(false);
                        // Lines look like this: "Generated line number X"
                        String lineNumber = ((String) record.value().value()).split(" ")[3];
                        firstValue.set(Integer.valueOf(lineNumber));
                    }
                    recordsLatch.countDown();
                }).build();

        // And run it again to resume from last offset.
        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine2");
            engine2.run();
        });

        // Assert that all lines were consumed.
        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isEqualTo(0);

        // Assert that first record was 6.
        assertThat(firstValue.get()).isEqualTo((NUMBER_OF_LINES / 2) + 1);

        engine2.close();
    }

    @Test
    void testOffsetIsCommittedUponCountdown() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.TASKS_MAX_CONFIG, "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> firstIteration = builder
                .using(props)
                .shutdown(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                        .after()
                        .records(2)
                        .build())
                .using(new TestEngineConnectorCallback())
                .notifying(record -> recordsLatch.countDown())
                .build();

        firstIteration.run();

        Awaitility.await()
                .atMost(5, TimeUnit.MINUTES)
                .untilAsserted(() -> assertThat(recordsLatch.getCount())
                        .isEqualTo(NUMBER_OF_LINES - 2));

        CountDownLatch latch = new CountDownLatch(NUMBER_OF_LINES - 2);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> secondIteration = builder
                .using(new TestEngineConnectorCallback())
                .notifying(record -> latch.countDown())
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            secondIteration.run();
        });

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(latch.getCount())
                        .isEqualTo(0L));
    }

    @Test
    void testOffsetIsCommittedBeforeCountdown() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.TASKS_MAX_CONFIG, "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> firstIteration = builder
                .using(props)
                .shutdown(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                        .before()
                        .records(2)
                        .build())
                .using(new TestEngineConnectorCallback())
                .notifying(record -> recordsLatch.countDown())
                .build();

        firstIteration.run();

        Awaitility.await()
                .atMost(5, TimeUnit.MINUTES)
                .untilAsserted(() -> assertThat(recordsLatch.getCount())
                        .isEqualTo(NUMBER_OF_LINES - 1));

        CountDownLatch latch = new CountDownLatch(NUMBER_OF_LINES - 3);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> secondIteration = builder
                .using(new TestEngineConnectorCallback())
                .notifying(record -> latch.countDown())
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            secondIteration.run();
        });

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(latch.getCount())
                        .isEqualTo(0L));
    }

    @Test
    void testOffsetIsCommittedBeforeCustomShutdown() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.TASKS_MAX_CONFIG, "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> firstIteration = builder
                .using(props)
                .shutdown(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                        .before()
                        .custom(event -> event
                                .record()
                                .value()
                                .value()
                                .equals("Generated line number 2"))
                        .build())
                .using(new TestEngineConnectorCallback())
                .notifying(record -> recordsLatch.countDown())
                .build();

        firstIteration.run();

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(recordsLatch.getCount())
                        .isEqualTo(NUMBER_OF_LINES - 1));

        CountDownLatch latch = new CountDownLatch(NUMBER_OF_LINES - 3);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> secondIteration = builder
                .using(new TestEngineConnectorCallback())
                .notifying(record -> latch.countDown())
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            secondIteration.run();
        });

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(latch.getCount())
                        .isEqualTo(0L));
    }

    @Test
    void testOffsetIsCommittedUponCustomShutdown() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.TASKS_MAX_CONFIG, "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> firstIteration = builder
                .using(props)
                .shutdown(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                        .after()
                        .custom(event -> event
                                .record()
                                .value()
                                .value()
                                .equals("Generated line number 2"))
                        .build())
                .using(new TestEngineConnectorCallback())
                .notifying(record -> recordsLatch.countDown())
                .build();

        firstIteration.run();

        Awaitility.await()
                .atMost(5, TimeUnit.MINUTES)
                .untilAsserted(() -> assertThat(recordsLatch.getCount())
                        .isEqualTo(NUMBER_OF_LINES - 2));

        CountDownLatch latch = new CountDownLatch(NUMBER_OF_LINES - 2);

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> secondIteration = builder
                .using(new TestEngineConnectorCallback())
                .notifying(record -> latch.countDown())
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            secondIteration.run();
        });

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(latch.getCount())
                        .isEqualTo(0L));
    }

    @Test
    @FixFor("debezium/dbz#3038")
    void testOffsetIsCommittedUponCustomShutdownInBatch() throws Exception {
        assertBatchShutdownCompletes(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                .after()
                .custom(event -> event.record().value().value().equals("Generated line number 2"))
                .build(), 2);
    }

    @Test
    @FixFor("debezium/dbz#3038")
    void testOffsetIsCommittedBeforeCustomShutdownInBatch() throws Exception {
        assertBatchShutdownCompletes(new DebeziumShutdown.Builder<ChangeEvent<SourceRecord, SourceRecord>>()
                .before()
                .custom(event -> event.record().value().value().equals("Generated line number 2"))
                .build(), 2);
    }

    /**
     * Stops a converting engine with a batch consumer through the given shutdown strategy, which matches the line
     * {@code triggeringLine}. The engine must complete successfully, and a second run must resume after that line.
     */
    private void assertBatchShutdownCompletes(DebeziumEngine.Shutdown<ChangeEvent<SourceRecord, SourceRecord>> shutdown, int triggeringLine)
            throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(ConnectorConfig.TASKS_MAX_CONFIG, "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");
        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class, Connect.class, Connect.class,
                ConvertingAsyncEngineBuilderFactory.class.getName());

        appendLinesToSource(NUMBER_OF_LINES);
        final AtomicBoolean completedWithSuccess = new AtomicBoolean(false);
        final AtomicReference<Throwable> completionError = new AtomicReference<>();

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> firstIteration = builder
                .using(props)
                .shutdown(shutdown)
                .using(new TestEngineConnectorCallback())
                .using((success, message, error) -> {
                    completedWithSuccess.set(success);
                    completionError.set(error);
                })
                .notifying((records, committer) -> {
                    for (ChangeEvent<SourceRecord, SourceRecord> record : records) {
                        committer.markProcessed(record);
                    }
                    committer.markBatchFinished();
                })
                .build();

        firstIteration.run();

        assertThat(completionError.get()).isNull();
        assertThat(completedWithSuccess.get()).isTrue();

        CountDownLatch latch = new CountDownLatch(NUMBER_OF_LINES - triggeringLine);
        final AtomicReference<Object> firstValue = new AtomicReference<>();

        final DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> secondIteration = builder
                .using(new TestEngineConnectorCallback())
                .using((success, message, error) -> {
                })
                .notifying((records, committer) -> {
                    for (ChangeEvent<SourceRecord, SourceRecord> record : records) {
                        firstValue.compareAndSet(null, record.value().value());
                        latch.countDown();
                        committer.markProcessed(record);
                    }
                    committer.markBatchFinished();
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            secondIteration.run();
        });

        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(latch.getCount())
                        .isEqualTo(0L));
        assertThat(firstValue.get()).isEqualTo("Generated line number " + (triggeringLine + 1));

        secondIteration.close();
    }

    @Test
    @FixFor("DBZ-8948")
    void testPollingCallbacksAreCalled() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        final CountDownLatch completionCallbackLatch = new CountDownLatch(1);
        final AtomicInteger recordCount = new AtomicInteger(0);
        final AtomicBoolean pollingStartedCallbackCalled = new AtomicBoolean(false);
        final AtomicBoolean pollingStoppedCallbackCalled = new AtomicBoolean(false);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using((success, message, error) -> {
                    if (success && error == null) {
                        completionCallbackLatch.countDown();
                    }
                })
                .notifying(r -> {
                    if (recordCount.incrementAndGet() == NUMBER_OF_LINES) {
                        throw new StopEngineException("Stopping after receiving expected number or records");
                    }
                })
                .using(new DebeziumEngine.ConnectorCallback() {

                    @Override
                    public void connectorStarted() {
                        isEngineRunning.compareAndExchange(false, true);
                    }

                    @Override
                    public void connectorStopped() {
                        isEngineRunning.compareAndExchange(true, false);
                    }

                    @Override
                    public void taskStarted() {
                        assertThat(pollingStartedCallbackCalled.get()).isFalse();
                        assertThat(pollingStoppedCallbackCalled.get()).isFalse();
                    }

                    @Override
                    public void taskStopped() {
                        assertThat(pollingStartedCallbackCalled.get()).isTrue();
                        assertThat(pollingStoppedCallbackCalled.get()).isTrue();
                    }

                    @Override
                    public void pollingStarted() {
                        pollingStartedCallbackCalled.set(true);
                    }

                    @Override
                    public void pollingStopped() {
                        pollingStoppedCallbackCalled.set(true);
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForEngineToStart();
        appendLinesToSource(NUMBER_OF_LINES);
        waitForEngineToStop();
        completionCallbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        assertThat(completionCallbackLatch.getCount()).isEqualTo(0);
        assertThat(pollingStartedCallbackCalled.get()).isTrue();
        assertThat(pollingStoppedCallbackCalled.get()).isTrue();
    }

    @Test
    @FixFor("DBZ-8948")
    void testCanStopEngineFromPollingCallback() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        final CountDownLatch completionCallbackLatch = new CountDownLatch(1);
        final AtomicBoolean pollingStartedCallbackCalled = new AtomicBoolean(false);
        final AtomicBoolean pollingStoppedCallbackCalled = new AtomicBoolean(false);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using((success, message, error) -> {
                    if (success && error == null) {
                        completionCallbackLatch.countDown();
                    }
                })
                .notifying(r -> {
                    throw new RuntimeException("Engine should stop in polling started callback and never reach to this point");
                })
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void pollingStarted() {
                        pollingStartedCallbackCalled.set(true);
                        try {
                            engine.close();
                        }
                        catch (IOException e) {
                            throw new RuntimeException("Closing engine failed with ", e);
                        }
                    }

                    @Override
                    public void pollingStopped() {
                        pollingStoppedCallbackCalled.set(true);
                    }
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        completionCallbackLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);

        assertThat(completionCallbackLatch.getCount()).isEqualTo(0);
        assertThat(pollingStartedCallbackCalled.get()).isTrue();
        // Polling stopped callback shouldn't be called as we call engine stop in polling start callback.
        assertThat(pollingStoppedCallbackCalled.get()).isFalse();
    }

    // simplified test just to demonstrate the generic issue
    @Test
    @FixFor("DBZ-9292")
    void testOffsetStorageFailure() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(EmbeddedEngineConfig.OFFSET_STORAGE.name(), KafkaFailureEmulatingOffsetStoreProvider.NAME);
        props.setProperty(EmbeddedEngineConfig.OFFSET_FLUSH_INTERVAL_MS.name(), "500");
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        CountDownLatch latch = new CountDownLatch(2);
        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    for (SourceRecord r : records) {
                        committer.markProcessed(r);
                    }

                    latch.countDown();
                    committer.markBatchFinished();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForEngineToStart();

        appendLinesToSource(1);
        latch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(latch.getCount()).isEqualTo(1);

        appendLinesToSource(1);
        latch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(latch.getCount()).isEqualTo(0);
        Awaitility.await().atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS).until(() -> FailureEmulatingOffsetBackingStore.counter.get() >= 2);
    }

    private void runEngineBasicLifecycleWithConsumer(final Properties props) throws IOException, InterruptedException {

        final LogInterceptor interceptor = new LogInterceptor(AsyncEmbeddedEngine.class);
        interceptor.setLoggerLevel(AsyncEmbeddedEngine.class, Level.DEBUG);

        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch allLatch = new CountDownLatch(6 * NUMBER_OF_LINES);

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying(r -> {
                    allLatch.countDown();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        for (int i = 0; i < 5; i++) {
            // Add a few more lines, and then verify they are consumed ...
            appendLinesToSource(NUMBER_OF_LINES);
            Thread.sleep(10);
        }
        allLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(allLatch.getCount()).isEqualTo(0);

        assertThat(interceptor.containsMessage("Using io.debezium.embedded.async.AsyncEmbeddedEngine$ParallelSmtConsumerProcessor processor"));

        stopEngine();
    }

    @Test
    @FixFor("DBZ-4664")
    void testOffsetCommitPolicyCalledDuringIdlePeriod() throws Exception {
        final AtomicBoolean idleCommitAttempted = new AtomicBoolean(false);
        final OffsetCommitPolicy trackingPolicy = (numberOfMessages, timeSinceLastCommit) -> {
            if (numberOfMessages == 0) {
                idleCommitAttempted.set(true);
            }
            return true;
        };

        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.NoOpConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());

        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(trackingPolicy)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                })
                .build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });
        waitForTasksToStart(1);

        Awaitility.await()
                .alias("Offset commit policy was not called during idle period")
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(idleCommitAttempted::get);

        stopEngine();
    }

    protected void stopEngine() {
        try {
            LOGGER.info("Stopping engine");
            engine.close();
            Awaitility.await().atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS).until(() -> !isEngineRunning.get());
        }
        catch (IOException e) {
            LOGGER.warn("Failed during engine stop", e);
            engineExecSrv.shutdownNow();
        }
        catch (ConditionTimeoutException e) {
            LOGGER.warn("Engine has not stopped on time");
            engineExecSrv.shutdownNow();
        }
    }

    protected void waitForEngineToStart() {
        Awaitility.await()
                .alias("Engine haven't started on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> isEngineRunning.get());
    }

    protected void waitForEngineToStop() {
        Awaitility.await()
                .alias("Engine haven't stopped on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> !isEngineRunning.get());
    }

    protected void waitForTasksToStart(int minRunningTasks) {
        Awaitility.await()
                .alias("Engine haven't started on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> runningTasks.get() >= minRunningTasks);
    }

    protected void appendLinesToSource(int numberOfLines) throws IOException {
        linesAdded += DebeziumEngineTestUtils.appendLinesToSource(inputFile, numberOfLines, linesAdded);
    }

    public static class TestEngineConnectorCallback implements DebeziumEngine.ConnectorCallback {
        @Override
        public void taskStarted() {
            runningTasks.incrementAndGet();
        }

        @Override
        public void taskStopped() {
            runningTasks.decrementAndGet();
        }

        @Override
        public void connectorStarted() {
            isEngineRunning.compareAndExchange(false, true);
        }

        @Override
        public void connectorStopped() {
            isEngineRunning.set(false);
        }
    }

    static class WaitInTaskStartConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return AsyncEmbeddedEngineTest.WaitInTaskStartTask.class;
        }
    }

    static class WaitInTaskStartTask extends SimpleSourceConnector.SimpleConnectorTask {

        public static CountDownLatch taskStartingLatch = new CountDownLatch(1);
        public static CountDownLatch continueLatch = new CountDownLatch(1);

        @Override
        public void start(Map<String, String> props) {
            taskStartingLatch.countDown();
            try {
                continueLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
            }
            catch (InterruptedException e) {
                throw new DebeziumException("Waiting for continuation of start was interrupted.");
            }
        }

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            return new ArrayList<SourceRecord>();
        }
    }

    public static class CloseTestTransform implements Transformation<SourceRecord> {

        public static boolean wasClosed;

        @Override
        public SourceRecord apply(SourceRecord record) {
            // Nothing to do.
            return null;
        }

        @Override
        public ConfigDef config() {
            // Nothing to do.
            return null;
        }

        @Override
        public void close() {
            wasClosed = true;
        }

        @Override
        public void configure(Map<String, ?> map) {
            wasClosed = false;
        }
    }

    public static class SwitchableDropTransform implements Transformation<SourceRecord> {

        public static final AtomicBoolean dropping = new AtomicBoolean(false);
        public static final AtomicInteger applied = new AtomicInteger(0);

        public static void reset(boolean drop) {
            dropping.set(drop);
            applied.set(0);
        }

        @Override
        public SourceRecord apply(SourceRecord record) {
            applied.incrementAndGet();
            return dropping.get() ? null : record;
        }

        @Override
        public ConfigDef config() {
            // Nothing to do.
            return null;
        }

        @Override
        public void close() {
            // Nothing to do.
        }

        @Override
        public void configure(Map<String, ?> map) {
            // Nothing to do.
        }
    }

    public static class OddIsNullTransform implements Transformation<SourceRecord> {

        public static AtomicInteger counter = new AtomicInteger(0);

        @Override
        public SourceRecord apply(SourceRecord record) {
            return (counter.incrementAndGet() % 2 == 0) ? record : null;
        }

        @Override
        public ConfigDef config() {
            // Nothing to do.
            return null;
        }

        @Override
        public void close() {
            // Nothing to do.
        }

        @Override
        public void configure(Map<String, ?> map) {
            // Nothing to do.
        }
    }

}
