/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.EmbeddedWorkerConfig;
import io.debezium.config.Instantiator;
import io.debezium.embedded.ConverterBuilder;
import io.debezium.embedded.DebeziumEngineCommon;
import io.debezium.embedded.EmbeddedEngineChangeEvent;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.EmbeddedEngineSignaler;
import io.debezium.embedded.EngineLoggingContext;
import io.debezium.embedded.Transformations;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.StopEngineException;
import io.debezium.engine.converter.HeaderConverter;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.engine.format.KeyValueChangeEventFormat;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.source.DebeziumSourceConnectorContext;
import io.debezium.engine.source.EngineSourceConnector;
import io.debezium.engine.source.EngineSourceConnectorContext;
import io.debezium.engine.source.EngineSourceTask;
import io.debezium.engine.source.EngineSourceTaskContext;
import io.debezium.engine.source.EngineTaskId;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.source.kafka.KafkaConnectSourceTaskContextAdapter;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.OffsetStoreProvider;
import io.debezium.storage.kafka.offset.KafkaConnectOffsetUtil;
import io.debezium.util.DelayStrategy;
import io.debezium.util.KafkaConnectUtil;
import io.debezium.util.Threads;

/**
 * Implementation of {@link DebeziumEngine} which allows to run multiple tasks in parallel and also
 * allows to process part or whole record processing pipeline in parallel.
 *
 * @see <a href="https://github.com/debezium/debezium-design-documents/blob/main/DDD-7.md">DDD-7</a>
 *
 * @author vjuranek
 */
public final class AsyncEmbeddedEngine<R> implements DebeziumEngine<R>, AsyncEngineConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(AsyncEmbeddedEngine.class);

    private final Configuration config;
    private final io.debezium.util.Clock clock;
    private final ClassLoader classLoader;
    private final Consumer<R> consumer;
    private final ChangeConsumer<R> handler;
    private final CompletionCallback completionCallback;
    private final Optional<ConnectorCallback> connectorCallback;
    private final CommitParticipants commitParticipants;
    private final Configuration workerConfig;
    private final OffsetCommitPolicy offsetCommitPolicy;
    private final EngineSourceConnector connector;
    private final Transformations transformations;
    private final HeaderConverter headerConverter;
    private final Function<SourceRecord, R> recordConverter;
    private final Function<R, SourceRecord> sourceConverter;

    private final AtomicReference<State> state = new AtomicReference<>(State.CREATING); // state must be changed only via setEngineState() method
    private final List<EngineSourceTask> tasks = new ArrayList<>();
    // Synchronized on itself, so that stopping the engine cannot miss a polling task that is just being submitted.
    private final List<Future<Void>> pollingFutures = new ArrayList<>();
    // Marks the threads which run the polling loop. The engine shutdown can be triggered from within the polling loop itself,
    // in which case it must not wait for the polling threads to terminate, as it would be waiting for itself.
    private final ThreadLocal<Boolean> pollingThread = ThreadLocal.withInitial(() -> false);
    private final ExecutorService taskService;
    private final ExecutorService recordService;
    private final Lock offsetCommitLock = new ReentrantLock();
    // A latch to make sure close() method finishes before we call completion callback, see also DBZ-7496.
    private final CountDownLatch shutDownLatch = new CountDownLatch(1);
    private final AtomicReference<Throwable> offsetCommitFailure = new AtomicReference<>();
    private Signaler signaler;
    private final Shutdown<R> shutdown;
    private final Watcher watcher;

    private AsyncEmbeddedEngine(Properties config,
                                Consumer<R> consumer,
                                ChangeConsumer<R> handler,
                                ClassLoader classLoader,
                                io.debezium.util.Clock clock,
                                CompletionCallback completionCallback,
                                ConnectorCallback connectorCallback,
                                OffsetCommitPolicy offsetCommitPolicy,
                                HeaderConverter headerConverter,
                                Function<SourceRecord, R> recordConverter,
                                Shutdown<R> shutdown,
                                List<CommitParticipant> commitParticipants) {

        this.config = Configuration.from(Objects.requireNonNull(config, "A connector configuration must be specified."));
        this.consumer = consumer;
        this.handler = handler;
        this.classLoader = classLoader == null ? Instantiator.getClassLoader() : classLoader;
        this.clock = clock == null ? io.debezium.util.Clock.system() : clock;
        this.completionCallback = completionCallback != null ? completionCallback : new DefaultCompletionCallback();
        this.connectorCallback = Optional.ofNullable(connectorCallback);
        this.commitParticipants = new CommitParticipants(commitParticipants, this.connectorCallback);
        this.headerConverter = headerConverter;
        this.recordConverter = recordConverter;
        this.sourceConverter = (record) -> ((EmbeddedEngineChangeEvent<?, ?, ?>) record).sourceRecord();
        this.shutdown = shutdown;

        // Ensure either user ChangeConsumer or Consumer is provided and validate supported records ordering is provided when relevant.
        if (this.handler == null & this.consumer == null) {
            throw new DebeziumException("Either java.util.function.Consumer or DebeziumEngine.ChangeConsumer must be specified.");
        }
        if (this.handler == null && RecordProcessingOrder.parse(this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER)) == null) {
            throw new DebeziumException(
                    String.format("'%s' is not a valid 'record.processing.order' options", this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER)));
        }

        // Create thread pools for executing tasks and record pipelines.
        taskService = Executors.newFixedThreadPool(this.config.getInteger(CommonConnectorConfig.TASKS_MAX, () -> 1));
        final String processingThreads = this.config.getString(AsyncEmbeddedEngine.RECORD_PROCESSING_THREADS);
        if (processingThreads == null || processingThreads.isBlank()) {
            // With an unbounded work queue a ThreadPoolExecutor never grows past its core size,
            // so the core must be the target parallelism; idle threads time out instead.
            final ThreadPoolExecutor defaultRecordService = new ThreadPoolExecutor(AsyncEngineConfig.AVAILABLE_CORES, AsyncEngineConfig.AVAILABLE_CORES,
                    60L, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
            defaultRecordService.allowCoreThreadTimeOut(true);
            recordService = defaultRecordService;
        }
        else {
            recordService = Executors.newFixedThreadPool(computeRecordThreads(processingThreads));
        }

        // Validate provided config and prepare Kafka worker config needed for Kafka stuff, like e.g. OffsetStore.
        if (!this.config.validateAndRecord(AsyncEngineConfig.CONNECTOR_FIELDS, LOGGER::error)) {
            DebeziumException e = new DebeziumException("Failed to start connector with invalid configuration (see logs for actual errors)", null);
            this.completionCallback.handle(false, "Failed to start connector with invalid configuration (see logs for actual errors)", e);
            throw e;
        }
        workerConfig = (new EmbeddedWorkerConfig(this.config.asMap(AsyncEngineConfig.ALL_FIELDS))).asDebeziumConfig();

        // Instantiate remaining required objects.
        try {
            this.offsetCommitPolicy = offsetCommitPolicy == null
                    ? Instantiator.getInstanceWithProperties(this.config.getString(AsyncEngineConfig.OFFSET_COMMIT_POLICY), config, this.classLoader)
                    : offsetCommitPolicy;
            transformations = new Transformations(Configuration.from(config));

            final Class<? extends SourceConnector> connectorClass = (Class<SourceConnector>) this.classLoader
                    .loadClass(this.config.getString(AsyncEngineConfig.CONNECTOR_CLASS));
            final SourceConnector connectConnector = connectorClass.getDeclaredConstructor().newInstance();
            this.connector = new EngineSourceConnector(connectConnector);
        }
        catch (Throwable t) {
            this.completionCallback.handle(false, "Failed to instantiate required class", t);
            throw new DebeziumException(t);
        }
        this.watcher = () -> () -> State.POLLING_TASKS.equals(state.get());
    }

    List<EngineSourceTask> tasks() {
        return tasks;
    }

    @Override
    public void run() {
        Throwable exitError = null;
        try {
            LOGGER.debug("Initializing connector and starting it.");
            setEngineState(State.CREATING, State.INITIALIZING);
            connector.connectConnector().start(initializeConnector());
            LOGGER.debug("Calling connector callback after connector has started.");
            connectorCallback.ifPresent(ConnectorCallback::connectorStarted);

            LOGGER.debug("Creating source tasks.");
            setEngineState(State.INITIALIZING, State.CREATING_TASKS);
            createSourceTasks(connector, tasks);

            LOGGER.debug("Starting source tasks.");
            setEngineState(State.CREATING_TASKS, State.STARTING_TASKS);
            startSourceTasks(tasks);

            LOGGER.debug("Starting tasks polling.");
            setEngineState(State.STARTING_TASKS, State.POLLING_TASKS);
            runTasksPolling(tasks);

            // Check the state first - if the polling was stopped by calling close() method (not by throwing StopEngineException),
            // engine is already in STOPPING state.
            if (State.canBeStopped(getEngineState())) {
                LOGGER.debug("Stopping " + AsyncEmbeddedEngine.class.getName());
                setEngineState(State.POLLING_TASKS, State.STOPPING);
                close(State.POLLING_TASKS);
            }
        }
        catch (Throwable t) {
            exitError = t;
            closeEngineWithException(exitError);
        }
        finally {
            finishShutDown(exitError);
        }
    }

    @Override
    public void close() throws IOException {
        LOGGER.debug("Engine shutdown called.");
        // Actual engine state may change until we pass all the checks, but in such case we fail in setEngineState() method.
        final State engineState = getEngineState();

        // Stopping the engine is not allowed from State.STARING_TASKS as we typically open connections during this phase and shutdown in another thread
        // may result in leaked connections and/or other unwanted side effects.
        // If the state in `engineState` is State.STARTING_CONNECTOR and the state has changed to State.STARING_TASKS now, we fail in setEngineState() right after
        // these checks, so we fail before calling actual engine shutdown.
        // Vice versa, if the state is State.STARTING_CONNECTOR, and we succeeded with setting the state to State.STOPPING, we eventually fail to set state before
        // calling startSourceTasks() as the state is not State.STARTING_CONNECTOR anymore.
        // See https://issues.redhat.com/browse/DBZ-2534 for more details.
        if (engineState == State.STARTING_TASKS) {
            throw new IllegalStateException("Cannot stop engine while tasks are starting, this may lead to leaked resource. Wait for the tasks to be fully started.");
        }

        // Stopping the tasks should be idempotent, but who knows, better to avoid situation when stop is called multiple times.
        if (engineState == State.STOPPING) {
            throw new IllegalStateException("Engine is already being shutting down.");
        }

        // Stopping already stopped engine very likely signals an error in the code using Debezium engine.
        // Moreover, doing any operations with already stopped engine is forbidden.
        if (engineState == State.STOPPED) {
            throw new IllegalStateException("Engine has been already shut down.");
        }

        LOGGER.debug("Stopping " + AsyncEmbeddedEngine.class.getName());
        // Engine state must not change during the checks above and has to be the same as the one stored in the `engineState`.
        setEngineState(engineState, State.STOPPING);
        close(engineState);
    }

    /**
     * For backward compatibility with tests and for testing purposes ONLY. MUST NOT be used in user applications!
     * Exposes tasks to a use defined consumer, which allows to run the tasks in tests.
     *
     * @param consumer {@link Consumer} for running tasks.
     */
    @VisibleForTesting
    public void runWithTask(final Consumer<SourceTask> consumer) {
        for (EngineSourceTask task : tasks) {
            consumer.accept(task.connectTask());
        }
    }

    /**
     * Shuts down the engine. Currently, it's limited only to closing header converter and stopping the source connector.
     *
     * @param stateBeforeStop {@link State} of the engine when the shutdown was requested.
     */
    private void close(final State stateBeforeStop) {
        try {
            stopConnector(tasks, stateBeforeStop);
        }
        catch (Exception e) {
            LOGGER.warn("Failed to stop connector properly: ", e);
        }
        if (headerConverter != null) {
            try {
                headerConverter.close();
            }
            catch (IOException e) {
                LOGGER.warn("Failed to close header converter: ", e);
            }
        }
        if (transformations != null) {
            try {
                transformations.close();
            }
            catch (IOException e) {
                LOGGER.warn("Failed to close transformations: ", e);
            }
        }
        shutDownLatch.countDown();
    }

    /**
     * Stops engine if needed upon the failure. The engine is stopped if it's not already stopped, or it's being stopped in right now.
     *
     * @param exitError {@link Throwable} which was thrown during the engine run and propagated to the main thread.
     */
    private void closeEngineWithException(Throwable exitError) {
        LOGGER.error("Engine has failed with ", exitError);

        final State stateBeforeStop = getEngineState();
        // Skip shutting down the engine if it's already being stopped.
        if (State.canBeStopped(stateBeforeStop)) {
            LOGGER.debug("Stopping " + AsyncEmbeddedEngine.class.getName());
            setEngineState(stateBeforeStop, State.STOPPING);
            try {
                close(stateBeforeStop);
            }
            catch (Throwable ct) {
                LOGGER.error("Failed to close the engine: ", ct);
            }
        }
    }

    /**
     * Finish engine shut down - move it into {@code STOPPED} state and call the completion callback.
     *
     * @param exitError {@link Throwable} which was thrown during engine run, {@code null} is engine finished without any issue.
     */
    private void finishShutDown(Throwable exitError) {
        try {
            shutDownLatch.await(config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS), TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Interrupted while waiting for shutdown to finish.");
        }
        LOGGER.info("Engine is stopped.");
        setEngineState(State.STOPPING, State.STOPPED);
        final Throwable commitFailure = offsetCommitFailure.get();
        // The completion handler reports the cause of an ExecutionException, so the commit failure has to be attached to it.
        final Throwable reportedError = exitError instanceof ExecutionException && exitError.getCause() != null ? exitError.getCause() : exitError;
        if (reportedError != null && commitFailure != null && commitFailure != reportedError
                && !Arrays.asList(reportedError.getSuppressed()).contains(commitFailure)) {
            // The engine failed before the final commit; keep the commit failure visible as well.
            reportedError.addSuppressed(commitFailure);
        }
        LOGGER.debug("Calling completion handler.");
        callCompletionHandler(exitError != null ? exitError : commitFailure);
    }

    /**
     * Initialize all the required pieces for initialization of the connector and returns configuration of the connector.
     *
     * @return {@link Map<String, String>} with connector configuration.
     */
    private Map<String, String> initializeConnector() throws Exception {
        LOGGER.debug("Preparing connector initialization");
        // Set the TCCL to the classloader used by engine. This is needed e.g. for Kafka classloaer which uses TCCL.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(this.classLoader);
        try {
            final String engineName = config.getString(AsyncEngineConfig.ENGINE_NAME);
            final String connectorClassName = config.getString(AsyncEngineConfig.CONNECTOR_CLASS);
            final Map<String, String> connectorConfig = KafkaConnectUtil.validateAndGetConnectorConfig(workerConfig, connector.connectConnector(), connectorClassName);

            LOGGER.debug("Initializing offset store, offset reader and writer");
            final OffsetStore offsetStore = createAndStartOffsetStore(connectorConfig); // TODO pass only Debezium config instead of connectorConfig (Kafka config map)
            // Wrapped to give the commit participants the checkpoints stored with the offsets, which the connector does not read.
            final OffsetStorageReader offsetReader = commitParticipants.restoring(offsetStore.createReader(engineName));
            // Wrapped to know which offsets each commit stored, see ConnectorCallback#offsetsCommitted(CommittedOffsets).
            final OffsetStorageWriter offsetWriter = new CommitTrackingOffsetStorageWriter(offsetStore.createWriter(engineName));
            if (config.getBoolean(AsyncEngineConfig.COMMIT_METRICS_ENABLED)) {
                commitParticipants.registerMetrics(engineName);
            }

            LOGGER.debug("Initializing Connect connector itself");
            connector.initialize(new EngineSourceConnectorContext(this, offsetStore, offsetReader, offsetWriter));

            return connectorConfig;
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalTccl);
        }
    }

    /**
     * Creates list of connector tasks to be started as the sources of records.
     *
     * @param connector {@link EngineSourceConnector} to which the source tasks belong to.
     * @param tasks {@link List<EngineSourceTask>} to be populated by the source tasks create in this method.
     */
    private void createSourceTasks(final EngineSourceConnector connector, final List<EngineSourceTask> tasks)
            throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        final Class<? extends Task> taskClass = connector.connectConnector().taskClass();
        final List<Map<String, String>> taskConfigs = connector.connectConnector().taskConfigs(config.getInteger(CommonConnectorConfig.TASKS_MAX, 1));
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Following task configurations will be used for creating tasks:");
            for (int i = 0; i < taskConfigs.size(); i++) {
                LOGGER.debug("Config #{}: {}", i, Configuration.from(taskConfigs.get(i)).withMaskedPasswords());
            }
        }

        if (taskConfigs.size() < 1) {
            LOGGER.warn("No task configuration provided.");
        }
        else {
            LOGGER.debug("Creating {} instance(s) of source task(s)", taskConfigs.size());
        }
        // Set the TCCL while creating source tasks to properly load other service like e.g. Snapshot service.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(this.classLoader);
        try {
            int taskId = 0;
            for (Map<String, String> taskConfig : taskConfigs) {
                final SourceTask task = (SourceTask) taskClass.getDeclaredConstructor().newInstance();
                final EngineTaskId connectorTaskId = new EngineTaskId(config.getString(EmbeddedEngineConfig.ENGINE_NAME.name()), ++taskId);
                final EngineSourceTaskContext taskContext = new EngineSourceTaskContext(
                        taskConfig,
                        connector.context().offsetStorageReader(),
                        connector.context().offsetStorageWriter(),
                        offsetCommitLock,
                        offsetCommitPolicy,
                        clock,
                        transformations,
                        connectorTaskId);
                // TODO: remove switching to Kafka
                task.initialize(
                        new KafkaConnectSourceTaskContextAdapter(taskContext.config(),
                                taskContext.offsetStorageReader()).getDelegate()); // Initialize Kafka Connect source task
                tasks.add(new EngineSourceTask(task, taskContext)); // Create new DebeziumSourceTask
            }
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalTccl);
        }
    }

    /**
     * Starts the source tasks.
     * The caller is responsible for handling possible error states.
     * However, all the tasks are awaited to either start of fail.
     *
     * @param tasks {@link List<EngineSourceTask>} of tasks to be started
     */
    private void startSourceTasks(final List<EngineSourceTask> tasks) throws Exception {
        LOGGER.debug("Starting source connector tasks.");
        final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(taskService);
        // Set the TCCL for the threads while starting the tasks.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        for (EngineSourceTask task : tasks) {
            taskCompletionService.submit(() -> {
                EngineLoggingContext.clear();
                try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                    Thread.currentThread().setContextClassLoader(this.classLoader);
                    task.connectTask().start(task.context().config());
                }
                finally {
                    Thread.currentThread().setContextClassLoader(originalTccl);
                }
                return null;
            });
        }

        final long taskStartupTimeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
        LOGGER.info("Waiting max. for {} ms for individual source tasks to start.", taskStartupTimeout);
        final int nTasks = tasks.size();
        Exception error = null;
        int failedTasks = 0;
        // To avoid leaked resources, we have to ensure that all tasks that were scheduled to start are really started before we continue with the execution in
        // the main (engine) thread and change engine state. If any of the scheduled tasks has failed, catch the exception, wait for other tasks to start and then
        // re-throw the exception and let engine stop already running tasks gracefully during the engine shutdown.
        for (int i = 0; i < nTasks; i++) {
            try {
                final Future<Void> taskFuture = taskCompletionService.poll(taskStartupTimeout, TimeUnit.MILLISECONDS);
                if (taskFuture != null) {
                    taskFuture.get(); // we need to retrieve the results to propagate eventual exceptions
                }
                else {
                    throw new InterruptedException("Time out while waiting for source task to start.");
                }

                LOGGER.debug("Started task #{} out of {} tasks.", i + 1, nTasks);
            }
            catch (Exception e) {
                LOGGER.debug("Task #{} (out of {} tasks) failed to start. Failed with", i + 1, nTasks, e);
                failedTasks++;

                // Store only the first error.
                if (error == null) {
                    error = e;
                }
                continue;
            }
            LOGGER.debug("Calling connector callback after task is started.");
            // TODO improve Debezium API and provide more info to the callback like id and config
            connectorCallback.ifPresent(ConnectorCallback::taskStarted);
        }

        // If at least one task failed to start, re-throw exception and abort the start of the connector.
        if (error != null) {
            LOGGER.error("{} task(s) out of {} failed to start.", failedTasks, nTasks);
            throw error;
        }
        else {
            LOGGER.info("All tasks have started successfully.");
        }
    }

    /**
     * Schedules polling of provided tasks and wait until all polling tasks eventually finish.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should poll for the records.
     */
    private void runTasksPolling(final List<EngineSourceTask> tasks)
            throws ExecutionException {
        LOGGER.debug("Calling connector callback before starting polling.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStarted);

        LOGGER.debug("Starting tasks polling.");
        final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(taskService);
        final String processorClassName = selectRecordProcessor();
        try {
            for (EngineSourceTask task : tasks) {
                final RecordProcessor<?> processor = createRecordProcessor(processorClassName, task);
                processor.initialize(recordService, transformations);
                synchronized (pollingFutures) {
                    pollingFutures.add(taskCompletionService.submit(new PollRecords(task, processor, state, pollingThread, commitParticipants)));
                }
            }
        }
        catch (RejectedExecutionException e) {
            if (getEngineState().compareTo(State.POLLING_TASKS) > 0) {
                LOGGER.debug("Engine stopped while submitting polling tasks, ignoring RejectedExecutionException and exiting gracefully.");
                return;
            }
            else {
                throw e;
            }
        }

        for (int i = 0; i < tasks.size(); i++) {
            try {
                taskCompletionService.take().get();
            }
            catch (InterruptedException | CancellationException e) {
                // We may hit here also RejectedExecutionException when the is another batch submitted for processing,
                // but for now we don't catch it and let pass it to the user in CompletionCallback so the user can react to it.
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                LOGGER.info("Task interrupted while polling.");
            }
            LOGGER.debug("Task #{} out of {} tasks has stopped polling.", i, tasks.size());
        }

        LOGGER.debug("Calling connector callback after polling has stopped.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStopped);
    }

    /**
     * Select {@link RecordProcessor} class based on the user configuration.
     *
     * @return Name of the class which should be used for creating {@link RecordProcessor} instances.
     */
    private String selectRecordProcessor() {
        // If the change consumer is provided, it has precedence over the consumer.
        if (handler != null && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtBatchProcessor.class.getName());
            return ParallelSmtBatchProcessor.class.getName();
        }
        if (handler != null && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertBatchProcessor.class.getName());
            return ParallelSmtAndConvertBatchProcessor.class.getName();
        }

        // Only Consumer is used, records may be processed non-sequentially.
        final RecordProcessingOrder processingOrder = RecordProcessingOrder.parse(this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER));
        if (processingOrder == RecordProcessingOrder.ORDERED && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtConsumerProcessor.class.getName());
            return ParallelSmtConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.ORDERED && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertConsumerProcessor.class.getName());
            return ParallelSmtAndConvertConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.UNORDERED && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtAsyncConsumerProcessor.class.getName());
            return ParallelSmtAsyncConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.UNORDERED && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertAsyncConsumerProcessor.class.getName());
            return ParallelSmtAndConvertAsyncConsumerProcessor.class.getName();
        }

        throw new IllegalStateException("Unable to select RecordProcessor, this should never happen.");
    }

    /**
     * Instantiate {@link RecordProcessor} based on the class name deremined in {@link AsyncEmbeddedEngine#selectRecordProcessor()} method.
     *
     * @return {@link RecordProcessor} instance which will be used for processing the records.
     */
    private RecordProcessor<?> createRecordProcessor(String processorClassName, EngineSourceTask task) {

        if (ParallelSmtBatchProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtBatchProcessor.create(new SourceRecordCommitter(task, commitParticipants),
                    handler,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAndConvertBatchProcessor.class.getName().equals(processorClassName)) {
            final SourceRecordCommitter sourceCommitter = new SourceRecordCommitter(task, commitParticipants);
            return ParallelSmtAndConvertBatchProcessor.create(new ConvertingRecordCommitter(sourceCommitter),
                    sourceCommitter,
                    recordConverter,
                    handler,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtConsumerProcessor.create(new SourceRecordCommitter(task, commitParticipants),
                    consumer,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAndConvertConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAndConvertConsumerProcessor.create(new SourceRecordCommitter(task, commitParticipants),
                    consumer,
                    recordConverter,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAsyncConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAsyncConsumerProcessor.create(new SourceRecordCommitter(task, commitParticipants),
                    (Consumer<SourceRecord>) consumer,
                    shutdown,
                    shutdownWorkflow(),
                    transformations,
                    watcher,
                    config.asMap());
        }
        if (ParallelSmtAndConvertAsyncConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAndConvertAsyncConsumerProcessor.create(new SourceRecordCommitter(task, commitParticipants),
                    consumer,
                    recordConverter,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    transformations,
                    config.asMap());
        }

        throw new IllegalStateException("Unable to create RecordProcessor instance, this should never happen.");
    }

    private Runnable shutdownWorkflow() {
        return () -> {
            try {
                close();
            }
            catch (IOException e) {
                throw new DebeziumException(e);
            }
        };
    }

    /**
     * Shuts down the {@link ExecutorService} which processes the change event records.
     * Waits {@code RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS} milliseconds for already submitted records to finish.
     * If the specified timeout is exceeded, the service is shut down immediately.
     */
    private void stopRecordService() {
        LOGGER.debug("Stopping records service.");
        final long shutdownTimeout = config.getLong(AsyncEngineConfig.RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS);
        try {
            recordService.shutdown();
            recordService.awaitTermination(shutdownTimeout, TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.info("Timed out while waiting for record service shutdown. Shutting it down immediately.");
        }
        finally {
            recordService.shutdownNow();
        }
    }

    /**
     * Stops task polling if they haven't stopped yet. Some tasks may be stuck in the polling, we should interrupt such tasks.
     */
    private void stopPollingIfNeeded() {
        synchronized (pollingFutures) {
            for (Future<Void> pollingFuture : pollingFutures) {
                if (!pollingFuture.isDone()) {
                    pollingFuture.cancel(true);
                }
            }
        }
    }

    /**
     * Waits up to {@code task.management.timeout.ms} for the polling threads to finish, so that the tasks are stopped only after
     * the in-flight batches are committed and never confirm offsets which aren't stored.
     * <p>
     * This wait is needed because the tasks are stopped on a dedicated executor (see {@link #stopSourceTasks(List)}) and therefore
     * the stop may run in parallel with a polling thread which is still processing a batch. {@code markProcessed()} advances the
     * in-memory offsets of the {@link SourceTask}, while only {@code commitOffsets()} stores them into the {@link OffsetStore}.
     * If the polling thread advanced the offsets after the final commit, {@code SourceTask.stop()} would confirm to the database
     * positions which were never stored (e.g. PostgreSQL would release the WAL for them) and the records in between would be lost
     * after the engine is restarted.
     */
    private void awaitPollingTermination() {
        if (pollingThread.get()) {
            return;
        }
        taskService.shutdown();
        try {
            if (!taskService.awaitTermination(config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS), TimeUnit.MILLISECONDS)) {
                LOGGER.warn("Polling of the tasks hasn't finished within the task management timeout, stopping the tasks anyway.");
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stops all the connector's tasks. There are no checks if the tasks were fully stated or already running, stop is always called.
     * Also tries to stop all the other tasks which may be still running or awaiting execution in the task's thread pool.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should be stopped.
     */
    private void stopSourceTasks(final List<EngineSourceTask> tasks) {
        // Clear interrupt flag so the graceful stop of the tasks is always attempted.
        Thread.interrupted();
        awaitPollingTermination();
        // The stop of the tasks has to run on a dedicated executor. When it's submitted to taskService, it's never scheduled in case
        // the polling threads are starved, see dbz#2442.
        final ExecutorService stopTaskService = Threads.newFixedThreadPool(AsyncEmbeddedEngine.class,
                config.getString(EmbeddedEngineConfig.ENGINE_NAME), "task-stop", Math.max(tasks.size(), 1));
        final Set<EngineTaskId> tasksNotStopped = ConcurrentHashMap.newKeySet();
        tasks.forEach(task -> tasksNotStopped.add(task.context().connectorTaskId()));
        try {
            LOGGER.debug("Stopping source connector tasks.");
            final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(stopTaskService);
            final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
            for (EngineSourceTask task : tasks) {
                final long commitTimeout = Configuration.from(task.context().config()).getLong(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS);
                taskCompletionService.submit(() -> {
                    EngineLoggingContext.clear();
                    try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                        Thread.currentThread().setContextClassLoader(this.classLoader);
                        try {
                            LOGGER.debug("Committing task's offset.");
                            commitOffsets(tracking(task.context().offsetStorageWriter()), task.context().offsetCommitLock(), task.context().clock(),
                                    commitTimeout, task.connectTask(), true, commitParticipants);
                        }
                        catch (InterruptedException e) {
                            // Keep the interrupt status for the rest of the stop; the failure is still recorded below.
                            Thread.currentThread().interrupt();
                            recordFinalOffsetCommitFailure(e);
                        }
                        catch (Exception e) {
                            // Any failure here (including the checked ones and runtime exceptions escaping the writer) would otherwise only reach
                            // the poll loop as an ExecutionException. The records were handed to the consumer, but their offsets are not stored.
                            recordFinalOffsetCommitFailure(e);
                        }
                        finally {
                            LOGGER.debug("Stopping Connect task.");
                            task.connectTask().stop();
                            tasksNotStopped.remove(task.context().connectorTaskId());
                        }
                    }
                    finally {
                        Thread.currentThread().setContextClassLoader(originalTccl);
                    }
                    return null;
                });
            }

            final long taskStopTimeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
            LOGGER.debug("Waiting max. for {} ms for individual source tasks to stop.", taskStopTimeout);
            final int nTasks = tasks.size();
            final long startTime = System.nanoTime();
            for (int i = 0; i < nTasks; i++) {
                final Future<Void> taskFuture = taskCompletionService.poll(taskStopTimeout, TimeUnit.MILLISECONDS);
                if (taskFuture != null) {
                    taskFuture.get(0, TimeUnit.MILLISECONDS); // we need to retrieve the results to propagate eventual exceptions
                }
                else {
                    throw new InterruptedException("Time out while waiting for source task to stop.");
                }
                // TODO move back to debug level once we stabilize the testsuite (or add similar log on info level for starting the tasks)
                LOGGER.info("Stopped task #{} out of {} tasks (it took {} ms to stop the task).", i + 1, nTasks, (System.nanoTime() - startTime) / 1_000_000);
                LOGGER.debug("Calling connector callback after task is stopped.");
                // TODO improve Debezium API and provide more info to the callback like id and config
                connectorCallback.ifPresent(ConnectorCallback::taskStopped);
            }

            // Some threads can still run start or poll tasks.
            LOGGER.debug("Stopping all remaining tasks if there are any.");
            taskService.shutdown();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Stopping of the tasks was interrupted, shutting down immediately.");
        }
        catch (Exception e) {
            LOGGER.warn("Failure during stopping tasks, stopping them immediately. Failed with ", e);
        }
        finally {
            // Make sure both executors are shut down and no other tasks can be run.
            taskService.shutdownNow();
            stopTaskService.shutdownNow();
            if (!tasksNotStopped.isEmpty()) {
                LOGGER.warn("Stopping of task(s) {} timed out or failed, the task(s) may still be running.", tasksNotStopped);
            }
        }
    }

    /**
     * Records the failure of the final offset commit done by {@link #stopSourceTasks(List)}, so the completion of the engine reports it.
     * The first failure is kept.
     *
     * @param e {@link Exception} which made the final offset commit fail.
     */
    private void recordFinalOffsetCommitFailure(Exception e) {
        LOGGER.error("Failed to commit the offsets while stopping the task", e);
        final DebeziumException failure = e instanceof DebeziumException ? (DebeziumException) e
                : new DebeziumException("Failed to commit the offsets while stopping the task", e);
        offsetCommitFailure.compareAndSet(null, failure);
    }

    /**
     * Stops {@link OffsetStore} used by engine if there is any.
     * If engine fails during initialization phase before connector context is created, the reference may be {@code null} and in such this method does nothing.
     *
     * @param connectorContext {@link DebeziumSourceConnectorContext} used by the connector or {@code null} if the context hasn't been initialized yet.
     */
    private void stopOffsetStore(final DebeziumSourceConnectorContext connectorContext) {
        commitParticipants.unregisterMetrics();
        if (connectorContext == null || connectorContext.offsetStore() == null) {
            LOGGER.debug("Offset store hasn't been initialized yet, closing of the offset store is skipped.");
            return;
        }

        LOGGER.debug("Stopping offset backing store.");
        try {
            connectorContext.offsetStore().stop();
        }
        catch (Exception e) {
            LOGGER.warn("Failed to stop offset backing store", e);
        }
    }

    /**
     * Stops connector's tasks if they are already running and then stops connector itself.
     *
     * @param tasks {@link List<EngineSourceTask>} of source task should be stopped now.
     */
    private void stopConnector(final List<EngineSourceTask> tasks, final State engineState) {
        if (State.shouldStopTasks(engineState)) {
            LOGGER.debug("Tasks were already started, stopping record service and tasks.");
            stopRecordService();
            stopPollingIfNeeded();
            stopSourceTasks(tasks);
        }
        stopOffsetStore(connector.context());
        LOGGER.debug("Stopping the connector.");
        connector.connectConnector().stop();
        LOGGER.debug("Calling connector callback after connector stop");
        connectorCallback.ifPresent(ConnectorCallback::connectorStopped);
    }

    /**
     * Calls provided implementation of {@link CompletionCallback}.
     *
     * @param error Error with which the engine has failed, {@code null} if the engine has finished successfully.
     */
    private void callCompletionHandler(final Throwable error) {
        if (error == null) {
            completionCallback.handle(
                    true, String.format("Connector '%s' completed normally.", config.getString(AsyncEngineConfig.CONNECTOR_CLASS)), null);
        }
        else {
            final Throwable realError = error instanceof ExecutionException ? error.getCause() : error;
            completionCallback.handle(false, error.getMessage(), realError);
        }
    }

    /**
     * Gets the current state of the engine.
     *
     * @return current {@link State} of the {@link AsyncEmbeddedEngine}.
     */
    private State getEngineState() {
        return state.get();
    }

    /**
     * Sets the new state of {@link AsyncEmbeddedEngine}.
     * Initial state is always {@code State.CREATING}.
     * State transition checks current engine state and if it doesn't correspond with expected state an exception is thrown as there is likely a bug in engine
     * implementation or usage.
     *
     * @param expectedState expected current {@link State} of the {@link AsyncEmbeddedEngine}.
     * @param requestedState new {@link State} of the {@link AsyncEmbeddedEngine} to be set.
     * @throws IllegalStateException The exception is thrown when expected engine state doesn't match the actual engine state.
     */
    private void setEngineState(final State expectedState, final State requestedState) {
        if (!state.compareAndSet(expectedState, requestedState)) {
            throw new IllegalStateException(
                    String.format("Cannot change engine state to '%s' as the engine is not in expected state '%s', current engine state is '%s'",
                            requestedState, expectedState, state.get()));
        }
        LOGGER.info("Engine state has changed from '{}' to '{}'", expectedState, requestedState);
    }

    /**
     * Determines which offset backing store should be used, instantiate it and starts the offset store.
     * <p>
     * {@link OffsetStoreProvider} is loaded via ServiceLoader (SPI), either based on its name or fully qualified class name.
     * If it's not found, it falls back to loading Kafka-based store via direct instantiation.
     *
     * @param connectorConfig {@link Map<String, String>} with the connector configuration.
     * @return {@link OffsetStore} instance used by the engine.
     */
    private OffsetStore createAndStartOffsetStore(final Map<String, String> connectorConfig) throws Exception {
        final String offsetStoreName = config.getString(AsyncEngineConfig.OFFSET_STORAGE);
        LOGGER.debug("Creating instance of offset store for '{}'", offsetStoreName);

        ServiceLoader<OffsetStoreProvider> providers = ServiceLoader.load(OffsetStoreProvider.class, classLoader);

        // Match by provider name first.
        Optional<OffsetStoreProvider> matchedProvider = providers.stream().map(ServiceLoader.Provider::get)
                .filter(p -> offsetStoreName.equals(p.getName())).findFirst();

        if (matchedProvider.isEmpty()) {
            // Match classname as a fallback.
            matchedProvider = providers.stream().map(ServiceLoader.Provider::get)
                    .filter(p -> p.getOffsetStoreClassName().isPresent())
                    .filter(p -> offsetStoreName.equals(p.getOffsetStoreClassName().get())).findFirst();
        }

        final OffsetStore offsetStore;
        if (matchedProvider.isPresent()) {
            LOGGER.info("Found offset store provider '{}' for '{}'", matchedProvider.get().getName(), offsetStoreName);
            offsetStore = matchedProvider.get().create(Configuration.from(connectorConfig));
        }
        else {
            // As the last resort, try legacy instantiation of Kafka OffsetBackingStore.
            LOGGER.debug("No ServiceLoader provider found for '{}', attempting direct instantiation of a Kafka OffsetBackingStore (legacy mode)", offsetStoreName);
            offsetStore = KafkaConnectOffsetUtil.createKafkaOffsetStoreWithAdapter(classLoader, offsetStoreName, connectorConfig);
        }
        // Before the store starts, so that a store that cannot write the offsets in the transaction of a participant isn't started.
        commitParticipants.checkOffsetStore(offsetStore);

        // Configure and start the offset store
        try {
            LOGGER.debug("Configuring and starting offset store");
            offsetStore.configure(workerConfig);
            offsetStore.start();
        }
        catch (Throwable t) {
            LOGGER.debug("Failed to start offset store, stopping it now");
            try {
                offsetStore.stop();
            }
            catch (Exception stopException) {
                t.addSuppressed(stopException);
            }
            throw t;
        }

        LOGGER.info("Offset store '{}' successfully started", offsetStoreName);
        return offsetStore;
    }

    /**
     * Commits the offset to {@link OffsetStore} via {@link OffsetStorageWriter}.
     *
     * @param offsetWriter {@link OffsetStorageWriter} which performs the flushing the offset into {@link OffsetStore}.
     * @param offsetCommitLock {@link Lock} which serializes the offset commits on the {@code offsetWriter}.
     * @param commitTimeout amount of time to wait for offset flush to finish before it's aborted.
     * @param task {@link SourceTask} which performs the offset commit.
     * @param failOnError {@code true} to throw a {@link DebeziumException} when the flush fails, {@code false} to log the failure and
     *            return {@code false}. A flush with nothing to commit is not a failure and returns {@code false} in both cases.
     * @param commitParticipants the participants prepared before the flush, whose checkpoints the flush stores with the offsets,
     *            and which are told about the result with the connector callback before the lock is released, so that they are told
     *            about the commits in the order they were made.
     * @return {@code true} if the offset was successfully committed, {@code false} otherwise.
     * @throws DebeziumException if {@code failOnError} is {@code true} and the offsets could not be committed.
     */
    private static boolean commitOffsets(final CommitTrackingOffsetStorageWriter offsetWriter, final Lock offsetCommitLock,
                                         final io.debezium.util.Clock clock, final long commitTimeout, final SourceTask task,
                                         final boolean failOnError, final CommitParticipants commitParticipants)
            throws InterruptedException, TimeoutException {
        if (!offsetCommitLock.tryLock(commitTimeout, TimeUnit.MILLISECONDS)) {
            if (failOnError) {
                throw new DebeziumException("Flush of the offsets skipped, concurrent flush didn't finish within " + commitTimeout + " ms.");
            }
            LOGGER.warn("Flush of the offsets skipped, concurrent flush didn't finish within {} ms.", commitTimeout);
            return false;
        }
        try {
            final Throwable transactionFailure = commitParticipants.transactionFailure();
            if (transactionFailure != null) {
                throw new DebeziumException("The offsets were not committed: a commit failed after the transactional commit participant "
                        + "wrote data in its transaction, so the engine makes no more commits. It resumes from the stored offsets when it starts again.",
                        transactionFailure);
            }
            final long timeout = clock.currentTimeInMillis() + commitTimeout;
            // Taken before the participants are prepared, so the commit stores only the offsets of records marked before prepare().
            if (!offsetWriter.takePending()) {
                LOGGER.trace("No offset to be committed.");
                return false;
            }
            final long commitId = offsetWriter.nextCommitId();
            try {
                commitParticipants.prepare(commitId);
            }
            catch (Exception e) {
                offsetWriter.cancelTaken();
                if (e instanceof InterruptedException) {
                    throw (InterruptedException) e;
                }
                if (failOnError || commitParticipants.transactionFailure() != null) {
                    throw new DebeziumException("A commit participant failed to prepare the commit, the offsets were not committed.", e);
                }
                LOGGER.warn("A commit participant failed to prepare the commit, the offsets were not committed.", e);
                return false;
            }
            if (!offsetWriter.beginFlush(commitTimeout, TimeUnit.MILLISECONDS, commitParticipants::checkpointed)) {
                final DebeziumException notBegun = new DebeziumException("The flush of the offsets did not begin.");
                commitParticipants.aborted(commitId, notBegun);
                if (commitParticipants.transactionFailure() != null) {
                    throw new DebeziumException("The flush of the offsets did not begin, and the transactional commit participant aborted its transaction.",
                            notBegun);
                }
                LOGGER.debug("The flush of the offsets did not begin, the offsets are kept for the next commit.");
                return false;
            }

            if (commitParticipants.isTransactional()) {
                commitInTransaction(offsetWriter, task, commitId, commitParticipants, clock, timeout);
                return true;
            }

            // A flush that could not start is handled after the try, so the catch below only sees the failures of the started flush.
            Future<Void> flush = null;
            try {
                flush = offsetWriter.doFlush((Throwable error, Void result) -> {
                });
                if (flush != null) {
                    flush.get(Math.max(timeout - clock.currentTimeInMillis(), 0), TimeUnit.MILLISECONDS);
                }
            }
            catch (InterruptedException e) {
                LOGGER.debug("Flush of the offsets interrupted, canceling the flush.");
                offsetWriter.cancelFlush();
                commitParticipants.aborted(commitId, e);
                throw e;
            }
            catch (Exception e) {
                offsetWriter.cancelFlush();
                commitParticipants.aborted(commitId, e);
                if (failOnError) {
                    // Keep the exception if it's already a DebeziumException rather than wrapping it again.
                    throw e instanceof DebeziumException ? (DebeziumException) e
                            : new DebeziumException("Flush of the offsets failed, the offsets were not committed.", e);
                }
                LOGGER.warn("Flush of the offsets failed, canceling the flush.", e);
                return false;
            }

            if (flush == null) {
                offsetWriter.cancelFlush();
                commitParticipants.aborted(commitId, new DebeziumException("The flush of the offsets failed."));
                if (failOnError) {
                    throw new DebeziumException("Flushing process probably failed, the offsets were not committed.");
                }
                LOGGER.warn("Flushing process probably failed, please check previous log for more details.");
                return false;
            }

            // The offsets are stored at this point, so a failure of the task commit is not a failure of the offset flush.
            try {
                task.commit();
            }
            catch (RuntimeException e) {
                LOGGER.warn("The offsets were stored, but the task failed to commit them.", e);
            }
            commitParticipants.committed(offsetWriter.committed());
            return true;
        }
        finally {
            offsetCommitLock.unlock();
        }
    }

    /**
     * The commit of {@link #commitOffsets} when the offsets are written in the transaction of a transactional commit participant: the
     * store writes them in the transaction, and the participant commits the transaction. Called with the commit lock held, after the
     * flush began. The store must hold the offsets in the transaction before the commit timeout; the participant bounds the
     * commit of its transaction itself.
     *
     * @param timeout the time by which the offsets must be written, as {@link io.debezium.util.Clock#currentTimeInMillis()}
     * @throws DebeziumException if the offsets could not be written in time or the transaction could not be committed; the engine
     *             then makes no more commits
     */
    private static void commitInTransaction(final CommitTrackingOffsetStorageWriter offsetWriter, final SourceTask task, final long commitId,
                                            final CommitParticipants commitParticipants, final io.debezium.util.Clock clock,
                                            final long timeout)
            throws InterruptedException {
        final long start = System.nanoTime();
        try {
            offsetWriter.doFlush(commitParticipants.transaction(commitId))
                    .get(Math.max(timeout - clock.currentTimeInMillis(), 0), TimeUnit.MILLISECONDS);
            commitParticipants.commit(commitId);
        }
        catch (Exception e) {
            offsetWriter.flushAborted();
            commitParticipants.aborted(commitId, e);
            if (e instanceof InterruptedException) {
                throw (InterruptedException) e;
            }
            throw new DebeziumException("The transaction of commit " + commitId + " failed after "
                    + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) + " ms, so its data and the offsets are stored together or not at all. "
                    + "The engine makes no more commits, and resumes from the stored offsets when it starts again.", e);
        }
        offsetWriter.flushCommitted();
        LOGGER.debug("Commit {} wrote the offsets in the transaction of the commit participant and committed it in {} ms.", commitId,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        // The source is told only now, since it may then discard what it would send again, as PostgreSQL does with its replication slot.
        try {
            task.commit();
        }
        catch (RuntimeException e) {
            LOGGER.warn("The offsets were stored, but the task failed to commit them.", e);
        }
        commitParticipants.committed(offsetWriter.committed());
    }

    @Override
    public Signaler getSignaler() {
        if (signaler == null) {
            var channels = tasks().stream()
                    .map(EngineSourceTask::signalChannelWriter)
                    .flatMap(Optional::stream)
                    .toList();

            signaler = new EmbeddedEngineSignaler(channels);
        }
        return signaler;
    }

    /**
     * Implementation of {@link Builder} which creates {@link AsyncEmbeddedEngine}.
     */
    public static final class AsyncEngineBuilder<R> implements Builder<R> {

        private Properties config;
        private Consumer<R> consumer;
        private ChangeConsumer<?> handler;
        private ClassLoader classLoader;
        private io.debezium.util.Clock clock;
        private CompletionCallback completionCallback;
        private ConnectorCallback connectorCallback;
        private OffsetCommitPolicy offsetCommitPolicy = null;
        private HeaderConverter headerConverter;
        private Function<SourceRecord, R> recordConverter;
        private ConverterBuilder converterBuilder;
        private Shutdown<R> shutdown;
        private final List<CommitParticipant> commitParticipants = new ArrayList<>();

        AsyncEngineBuilder() {
            this((KeyValueHeaderChangeEventFormat<?, ?, ?>) null);
        }

        AsyncEngineBuilder(ChangeEventFormat<?> format) {
            this(KeyValueHeaderChangeEventFormat.of(null, format.getValueFormat(), null));
        }

        AsyncEngineBuilder(KeyValueChangeEventFormat<?, ?> format) {
            this(format instanceof KeyValueHeaderChangeEventFormat ? (KeyValueHeaderChangeEventFormat) format
                    : KeyValueHeaderChangeEventFormat.of(format.getKeyFormat(), format.getValueFormat(), null));
        }

        AsyncEngineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
            if (format != null) {
                this.converterBuilder = new ConverterBuilder();
                this.converterBuilder.using(format);
            }
        }

        @Override
        public Builder<R> notifying(final Consumer<R> consumer) {
            this.consumer = consumer;
            if (config.contains(AsyncEngineConfig.RECORD_PROCESSING_WITH_SERIAL_CONSUMER.name())
                    && config.getProperty(AsyncEngineConfig.RECORD_PROCESSING_WITH_SERIAL_CONSUMER.name()).equalsIgnoreCase("true")) {
                if (recordConverter == null) {
                    this.handler = buildDefaultChangeConsumer((Consumer<SourceRecord>) consumer);
                }
                else {
                    this.handler = buildConvertingChangeConsumer(consumer, recordConverter);
                }
            }
            return this;
        }

        @Override
        public Builder<R> notifying(final ChangeConsumer<R> handler) {
            this.handler = handler;
            if (!config.contains(CommonConnectorConfig.TOMBSTONES_ON_DELETE.name()) && !handler.supportsTombstoneEvents()) {
                LOGGER.info("Consumer doesn't support tombstone events, setting '{}' to false.", CommonConnectorConfig.TOMBSTONES_ON_DELETE.name());
                config.put(CommonConnectorConfig.TOMBSTONES_ON_DELETE.name(), "false");
            }
            return this;
        }

        @Override
        public Builder<R> shutdown(Shutdown<R> shutdown) {
            this.shutdown = shutdown;

            return this;
        }

        @Override
        public Builder<R> using(final Properties config) {
            this.config = config;
            if (converterBuilder != null) {
                converterBuilder.using(config);
            }
            return this;
        }

        @Override
        public Builder<R> using(final ClassLoader classLoader) {
            this.classLoader = classLoader;
            return this;
        }

        @Override
        public Builder<R> using(final Clock clock) {
            this.clock = clock::millis;
            return this;
        }

        @Override
        public Builder<R> using(final CompletionCallback completionCallback) {
            this.completionCallback = completionCallback;
            return this;
        }

        @Override
        public Builder<R> using(final ConnectorCallback connectorCallback) {
            this.connectorCallback = connectorCallback;
            return this;
        }

        @Override
        public Builder<R> using(final OffsetCommitPolicy policy) {
            this.offsetCommitPolicy = policy;
            return this;
        }

        @Override
        public Builder<R> using(final CommitParticipant participant) {
            this.commitParticipants.add(Objects.requireNonNull(participant, "A commit participant must not be null."));
            return this;
        }

        @Override
        public DebeziumEngine<R> build() {
            if (converterBuilder != null) {
                headerConverter = converterBuilder.headerConverter();
                recordConverter = converterBuilder.toFormat(headerConverter);
            }
            return new AsyncEmbeddedEngine(config,
                    consumer,
                    handler,
                    classLoader,
                    clock,
                    completionCallback,
                    connectorCallback,
                    offsetCommitPolicy,
                    headerConverter,
                    recordConverter,
                    shutdown,
                    commitParticipants);
        }
    }

    /**
     * Build the default {@link ChangeConsumer} from provided custom {@link Consumer}.
     *
     * @param consumer {@link Consumer} provided by the user.
     * @return {@link ChangeConsumer} which use user-provided {@link Consumer} for processing the Debezium records.
     */
    private static ChangeConsumer<SourceRecord> buildDefaultChangeConsumer(Consumer<SourceRecord> consumer) {
        return new ChangeConsumer<>() {

            /**
             * The default implementation of {@link ChangeConsumer}.
             * On every record, it calls the consumer, and then only marks the record
             * as processed when accept returns. Additionally, it handles StopEngineException
             * and ensures that we always try and mark a batch as finished, even with exceptions.
             *
             * @param records the records to be processed
             * @param committer the committer that indicates to the system that we are finished
             *
             * @throws Exception
             */
            @Override
            public void handleBatch(final List<SourceRecord> records, final RecordCommitter<SourceRecord> committer) throws InterruptedException {
                for (SourceRecord record : records) {
                    try {
                        consumer.accept(record);
                        committer.markProcessed(record);
                    }
                    catch (StopEngineException ex) {
                        // Ensure that we mark the record as finished in this case.
                        committer.markProcessed(record);
                        break;
                    }
                }
                committer.markBatchFinished();
            }
        };
    }

    /**
     * Build the {@link ChangeConsumer} from provided custom {@link Consumer} which convert records to requested format before passing them
     * to the custom {@link Consumer}.
     *
     * @param consumer {@link Consumer} provided by the user.
     * @return {@link ChangeConsumer} which use user-provided {@link Consumer} for processing the Debezium records.
     */
    private static ChangeConsumer buildConvertingChangeConsumer(Consumer consumer, Function<SourceRecord, ?> recordConverter) {
        return new ChangeConsumer<SourceRecord>() {

            @Override
            public void handleBatch(final List<SourceRecord> records, final RecordCommitter<SourceRecord> committer) throws InterruptedException {
                for (SourceRecord record : records) {
                    try {
                        consumer.accept(recordConverter.apply(record));
                        committer.markProcessed(record);
                    }
                    catch (StopEngineException ex) {
                        // Ensure that we mark the record as finished in this case.
                        committer.markProcessed(record);
                        break;
                    }
                }
                committer.markBatchFinished();
            }
        };
    }

    /**
     * Determines the size of the thread pool which will be used for processing records. The value can be either number (provided as a {@code String} value) or
     * a predefined placeholder from {@link ProcessingCores} enumeration.
     *
     * @param recordProcessingThreads Requested number of processing threads as a {@code String}. It can be a number or predefined placeholder.
     * @return Requested number of threads.
     */
    private int computeRecordThreads(final String recordProcessingThreads) {
        // First check if it's some our placeholder constant.
        final ProcessingCores pc = ProcessingCores.parse(recordProcessingThreads);
        if (pc != null) {
            return pc.getCores();
        }

        // If it's not a placeholder, assume it's a number and eventually throw an exception is it's not.
        final int cores = Integer.valueOf(recordProcessingThreads);
        if (cores <= 0) {
            throw new IllegalArgumentException("Number of cores cannot be negative or zero!");
        }
        return cores;
    }

    /**
     * Enum with possible placeholders for number of cores to be used record processing.
     * Currently only {@code AVAILABLE_CORES} for using all available cores is supported.
     */
    private enum ProcessingCores {
        // Use all available cores of the machine.
        AVAILABLE_CORES("AVAILABLE_CORES", AsyncEngineConfig.AVAILABLE_CORES);

        private final String coresPlaceholder;
        private final int cores;

        ProcessingCores(final String coresPlaceholder, final int cores) {
            this.coresPlaceholder = coresPlaceholder;
            this.cores = cores;
        }

        public int getCores() {
            return cores;
        }

        public static ProcessingCores parse(final String value) {
            if (value == null) {
                return null;
            }
            final String trimmedValue = value.trim();
            for (ProcessingCores processingCores : ProcessingCores.values()) {
                if (processingCores.coresPlaceholder.equalsIgnoreCase(trimmedValue)) {
                    return processingCores;
                }
            }
            return null;
        }
    }

    /**
     * Determines how the records will be processed.
     * Currently only sequential processing ("ORDERED") and non-sequential processing ("UNORDERED") modes are supported.
     */
    private enum RecordProcessingOrder {
        // All records will be processed in the same order in which were obtained from the database.
        ORDERED("ORDERED"),
        // Records will be processed in completely arbitrary order.
        UNORDERED("UNORDERED");
        // TODO
        // Records with the same key will be processed in the same order in which they were obtained from the database, but records with different keys may be processed
        // out of order.
        // ORDERED_PER_KEY

        private final String orderingPlaceholder;

        RecordProcessingOrder(final String orderingPlaceholder) {
            this.orderingPlaceholder = orderingPlaceholder;
        }

        public static RecordProcessingOrder parse(String value) {
            if (value == null) {
                return null;
            }
            final String trimmedValue = value.trim();
            for (RecordProcessingOrder processingOrder : RecordProcessingOrder.values()) {
                if (processingOrder.orderingPlaceholder.equalsIgnoreCase(trimmedValue)) {
                    return processingOrder;
                }
            }
            return null;
        }
    }

    /**
     * Possible engine states.
     * Engine state must be changed only via {@link AsyncEmbeddedEngine#setEngineState(State, State)} method.
     */
    private enum State {
        // Order of the possible states is important, enum ordinal is used for state comparison.
        CREATING, // the engine is being started, which mostly means engine object is being created or was already created, but run() method wasn't called yet
        INITIALIZING, // initializing the connector
        CREATING_TASKS, // creating connector tasks
        STARTING_TASKS, // starting connector tasks
        POLLING_TASKS, // running tasks polling, this is the main phase when the data are produced
        STOPPING, // the engine is being stopped
        STOPPED; // engine has been stopped, final state, cannot move any further from this state and any call on engine in this state should fail

        /**
         * Given the engine state, determines if the connector tasks were already started and should be stopped.
         *
         * @param state Engine {@link State} when the shutdown was called.
         * @return {@code true} if connector tasks were already started, {@code false otherwise}.
         */
        public static boolean shouldStopTasks(State state) {
            return State.STARTING_TASKS.compareTo(state) <= 0;
        }

        /**
         * Given engine state, determines if engine can be stopped when it's in this state.
         *
         * @param state Engine {@link State} from which engine shutdown is intended to be called.
         * @return {@code true} if engine can be stopped, {@code false} otherwise.
         */
        public static boolean canBeStopped(State state) {
            return State.STOPPING.compareTo(state) > 0;
        }
    }

    /**
     * Default completion callback which just logs the error. If connector finishes successfully it does nothing.
     */
    private static class DefaultCompletionCallback implements CompletionCallback {
        @Override
        public void handle(final boolean success, final String message, final Throwable error) {
            if (!success) {
                LOGGER.error(message, error);
            }
        }
    }

    /**
     * {@link Callable} which in the loop polls the connector for the records.
     * If there are any records, they are passed to the provided processor.
     * The {@link Callable} is {@link RetryingCallable} - if the {@link RetriableException}
     * is thrown, the {@link Callable} is executed again according to configured {@link DelayStrategy} and number of retries.
     *
     * The polling runs in an infinite polling loop until close() is called or exception is thrown.
     * The only exception is catching {@link StopEngineException}, which also leads to finishing the polling loop,
     * but in this case the shutdown is graceful.
     */
    private static class PollRecords extends RetryingCallable<Void> {
        final EngineSourceTask task;
        final RecordProcessor processor;
        final AtomicReference<State> engineState;
        final ThreadLocal<Boolean> pollingThread;
        private final SourceRecordCommitter committer;

        PollRecords(final EngineSourceTask task, final RecordProcessor processor, final AtomicReference<State> engineState,
                    final ThreadLocal<Boolean> pollingThread, final CommitParticipants commitParticipants) {
            super(Configuration.from(task.context().config()).getInteger(EmbeddedEngineConfig.ERRORS_MAX_RETRIES));
            this.task = task;
            this.processor = processor;
            this.engineState = engineState;
            this.pollingThread = pollingThread;
            this.committer = new SourceRecordCommitter(task, commitParticipants);
        }

        @Override
        public Void doCall() throws Exception {
            // Mark the thread, so that the engine shutdown triggered from within the record processing (e.g. by a Shutdown
            // strategy, which calls close() synchronously on this thread) doesn't wait for the polling threads to terminate
            // and thus doesn't wait for itself.
            pollingThread.set(true);
            try {
                return pollRecords();
            }
            finally {
                pollingThread.remove();
            }
        }

        private Void pollRecords() throws Exception {
            while (engineState.get() == State.POLLING_TASKS) {
                LOGGER.trace("Thread {} running task {} starts polling for records.", Thread.currentThread().getName(), task.connectTask());
                EngineLoggingContext.clear();
                final List<SourceRecord> changeRecords;
                try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                    changeRecords = task.connectTask().poll(); // blocks until there are values ...
                }
                LOGGER.trace("Thread {} polled {} records.", Thread.currentThread().getName(), changeRecords == null ? "no" : changeRecords.size());
                if (changeRecords != null && !changeRecords.isEmpty()) {
                    try {
                        processor.processRecords(changeRecords);
                    }
                    catch (StopEngineException e) {
                        LOGGER.debug("Interrupting polling loop due to receiving StopEngineException.");
                        break;
                    }
                }
                else {
                    LOGGER.trace("No records.");
                    committer.markBatchFinished();
                }
            }
            return null;
        }

        @Override
        public DelayStrategy delayStrategy() {
            final Configuration config = Configuration.from(task.context().config());
            return DelayStrategy.exponential(Duration.ofMillis(config.getInteger(EmbeddedEngineConfig.ERRORS_RETRY_DELAY_INITIAL_MS)),
                    Duration.ofMillis(config.getInteger(EmbeddedEngineConfig.ERRORS_RETRY_DELAY_MAX_MS)));
        }
    }

    /**
     * The writer of the tasks, which the engine created in {@link #initializeConnector}.
     */
    private static CommitTrackingOffsetStorageWriter tracking(final OffsetStorageWriter offsetWriter) {
        return (CommitTrackingOffsetStorageWriter) offsetWriter;
    }

    /**
     * The default implementation of {@link RecordCommitter}.
     * The implementation is not thread safe and the caller has to ensure it's used in thread safe manner.
     */
    private static class SourceRecordCommitter implements RecordCommitter<SourceRecord> {

        final SourceTask task;
        final CommitTrackingOffsetStorageWriter offsetWriter;
        final Lock offsetCommitLock;
        final OffsetCommitPolicy offsetCommitPolicy;
        final io.debezium.util.Clock clock;
        final long commitTimeout;
        final CommitParticipants commitParticipants;

        private long recordsSinceLastCommit = 0;
        private long timeOfLastCommitMillis = 0;

        SourceRecordCommitter(final EngineSourceTask task, final CommitParticipants commitParticipants) {
            this.task = task.connectTask();
            this.commitParticipants = commitParticipants;
            this.offsetWriter = tracking(task.context().offsetStorageWriter());
            this.offsetCommitLock = task.context().offsetCommitLock();
            this.offsetCommitPolicy = task.context().offsetCommitPolicy();
            this.clock = task.context().clock();
            this.commitTimeout = Configuration.from(task.context().config()).getLong(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS);
        }

        @Override
        public void markProcessed(SourceRecord record) throws InterruptedException {
            task.commitRecord(record, null);
            recordsSinceLastCommit += 1;
            offsetWriter.offset(record.sourcePartition(), record.sourceOffset());
        }

        @Override
        public void markBatchFinished() throws InterruptedException {
            final Duration durationSinceLastCommit = Duration.ofMillis(clock.currentTimeInMillis() - timeOfLastCommitMillis);
            if (offsetCommitPolicy.performCommit(recordsSinceLastCommit, durationSinceLastCommit)) {
                try {
                    if (commitOffsets(offsetWriter, offsetCommitLock, clock, commitTimeout, task, false, commitParticipants)) {
                        recordsSinceLastCommit = 0;
                        timeOfLastCommitMillis = clock.currentTimeInMillis();
                    }
                }
                catch (TimeoutException e) {
                    throw new DebeziumException("Timed out while waiting for committing task offset", e);
                }
            }
        }

        @Override
        public void markProcessed(SourceRecord record, Offsets sourceOffsets) throws InterruptedException {
            DebeziumEngineCommon.SourceRecordOffsets offsets = (DebeziumEngineCommon.SourceRecordOffsets) sourceOffsets;
            SourceRecord recordWithUpdatedOffsets = new SourceRecord(record.sourcePartition(), offsets.getOffsets(), record.topic(),
                    record.kafkaPartition(), record.keySchema(), record.key(), record.valueSchema(), record.value(),
                    record.timestamp(), record.headers());
            markProcessed(recordWithUpdatedOffsets);
        }

        @Override
        public Offsets buildOffsets() {
            return new DebeziumEngineCommon.SourceRecordOffsets();
        }
    }

    /**
     * Implementation of {@link RecordCommitter} which convert records to {@link SourceRecord}s and pass them to {@link SourceRecordCommitter}.
     * The implementation is not thread safe and the caller has to ensure it's used in thread safe manner.
     */
    private class ConvertingRecordCommitter implements RecordCommitter<R> {

        private final SourceRecordCommitter delegate;

        ConvertingRecordCommitter(final SourceRecordCommitter delegate) {
            this.delegate = delegate;
        }

        @Override
        public void markProcessed(R record) throws InterruptedException {
            delegate.markProcessed(sourceConverter.apply(record));
        }

        @Override
        public void markBatchFinished() throws InterruptedException {
            delegate.markBatchFinished();
        }

        @Override
        public void markProcessed(R record, Offsets sourceOffsets) throws InterruptedException {
            delegate.markProcessed(sourceConverter.apply(record), sourceOffsets);
        }

        @Override
        public Offsets buildOffsets() {
            return delegate.buildOffsets();
        }
    }
}
