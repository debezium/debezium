/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.engine;

import java.io.Closeable;
import java.time.Clock;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.debezium.DebeziumException;
import io.debezium.common.annotation.Incubating;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.engine.format.KeyValueChangeEventFormat;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.format.SerializationFormat;
import io.debezium.engine.spi.OffsetCommitPolicy;

/**
 * A mechanism for running a single Kafka Connect {@link SourceConnector} within an application's process. The engine
 * is entirely standalone and only talks with the source system; no Kafka, Kafka Connect, or Zookeeper processes are needed.
 * Applications using the engine simply set one up and supply a {@link Consumer consumer function} to which the
 * engine will pass all records containing database change events.
 * <p>
 * With the engine, the application that runs the connector assumes all responsibility for fault tolerance,
 * scalability, and durability. Additionally, applications must specify how the engine can store its relational database
 * schema history and offsets. By default, this information will be stored in memory and will thus be lost upon application
 * restart.
 * <p>
 * Engine Is designed to be submitted to an {@link Executor} or {@link ExecutorService} for execution by a single
 * thread, and a running connector can be stopped either by calling {@link #stop()} from another thread or by interrupting
 * the running thread (e.g., as is the case with {@link ExecutorService#shutdownNow()}).
 *
 * @author Randall Hauch
 */
public interface DebeziumEngine<R> extends Runnable, Closeable {

    String OFFSET_FLUSH_INTERVAL_MS_PROP = "offset.flush.interval.ms";

    /**
     * @return this engine's signaler, if it supports signaling
     * @throws UnsupportedOperationException if signaling is not supported by this engine
     */
    @Incubating
    default Signaler getSignaler() {
        throw new UnsupportedOperationException("Signaling is not supported by this engine");
    }

    /**
     * A callback function to be notified when the connector completes.
     */
    interface CompletionCallback {
        /**
         * Handle the completion of the embedded connector engine.
         *
         * @param success {@code true} if the connector completed normally, or {@code false} if the connector produced an error
         *            that prevented startup or premature termination.
         * @param message the completion message; never null
         * @param error the error, or null if there was no exception
         */
        void handle(boolean success, String message, Throwable error);
    }

    /**
     * Callback function which informs users about the various stages a connector goes through during startup
     */
    interface ConnectorCallback {

        /**
         * Called after a connector has been successfully started by the engine; i.e. {@link SourceConnector#start(Map)} has
         * completed successfully
         */
        default void connectorStarted() {
            // nothing by default
        }

        /**
         * Called after a connector has been successfully stopped by the engine; i.e. {@link SourceConnector#stop()} has
         * completed successfully
         */
        default void connectorStopped() {
            // nothing by default
        }

        /**
         * Called after a connector task has been successfully started by the engine; i.e. {@link SourceTask#start(Map)} has
         * completed successfully
         */
        default void taskStarted() {
            // nothing by default
        }

        /**
         * Called after a connector task has been successfully stopped by the engine; i.e. {@link SourceTask#stop()} has
         * completed successfully
         */
        default void taskStopped() {
            // nothing by default
        }

        /**
         * Called after all the tasks have been successfully started and engine has moved to polling phase, but before actual polling is started.
         */
        default void pollingStarted() {
            // nothing by default
        }

        /**
         * Called after all the tasks have successfully exited from the polling loop, i.e. the callback is not called when any of the tasks has thrown
         * exception during polling or was interrupted abruptly.
         */
        default void pollingStopped() {
            // nothing by default
        }

        /**
         * Called after the engine stored in the offset store the offsets of the records marked as processed, that is, after a
         * commit that {@link RecordCommitter#markBatchFinished()} or the stop of the engine performed succeeded. It is not called
         * when there was nothing to commit or the commit failed.
         * <p>
         * The tasks of a connector share the offsets to commit: a commit stores the offsets that every task marked before it
         * started, whichever task triggered it, and {@code committed} tells which ones. The offsets marked while it runs are
         * stored by the next commit. A consumer that keeps state for the records it delivered can use it to drop the state of the
         * records that the source no longer sends again after a restart: the source resumes after the stored offset of each
         * partition.
         * <p>
         * A commit in {@link RecordCommitter#markBatchFinished()} calls it on the thread that called that method, before the method
         * returns. The engine calls it while it holds the lock that serializes the commits, so the calls follow the order of the
         * commits, and the next commit waits for the call to return: it should be short.
         * <p>
         * An exception thrown by this method is logged and does not fail the commit, whose offsets are already stored.
         *
         * @param committed the offsets the commit stored
         */
        default void offsetsCommitted(CommittedOffsets committed) {
            // nothing by default
        }
    }

    /**
     * The offsets that a commit of the engine stored in the offset store, passed to
     * {@link ConnectorCallback#offsetsCommitted(CommittedOffsets)}.
     */
    interface CommittedOffsets {

        /**
         * @return the number of the commit: the commits of an engine are numbered from 1 in the order the engine made them. The
         *         numbering starts again when the engine starts.
         */
        long id();

        /**
         * @return the offsets the commit stored, by source partition: for each partition, the offset of the last record marked as
         *         processed before the commit started. The map cannot be modified.
         */
        Map<Map<String, ?>, Map<String, ?>> offsets();
    }

    /**
     * A component that takes part in the offset commits of the engine, registered with {@link Builder#using(CommitParticipant)}.
     * <p>
     * The engine prepares the participants before it stores the offsets, stores the checkpoint that each one returns together with
     * the offsets, and tells them the result. Each commit runs these steps while the engine holds the lock that serializes the
     * commits:
     * <ol>
     * <li>It stops if no record was marked as processed since the last commit.</li>
     * <li>It calls {@link #prepare(long)} on each participant, in the order they were registered. If one fails, it calls
     * {@link #aborted(long, Throwable)} on the ones it already prepared, and stores nothing.</li>
     * <li>It writes the checkpoint of each participant in the offset of every source partition that the commit stores, under keys
     * that start with {@code __debezium.commit.<name>.}, so that the checkpoint and the offsets are stored together.</li>
     * <li>It stores the offsets. If that fails, it calls {@link #aborted(long, Throwable)} on each participant.</li>
     * <li>It calls {@link #committed(CommittedOffsets)} on each participant, and then
     * {@link ConnectorCallback#offsetsCommitted(CommittedOffsets)}.</li>
     * </ol>
     * Every commit of the engine runs these steps: the ones of {@link RecordCommitter#markBatchFinished()}, including the ones
     * for records dropped by a transformation and for polls that return no records, and the one when the engine stops.
     * <p>
     * When the engine starts, the connector reads the offsets without the checkpoints, and the engine passes the checkpoint
     * stored with the offset of each source partition to {@link #restored(Map, Map)}.
     * <p>
     * The engine waits for each method to return before the next commit, so the methods should be short.
     */
    @Incubating
    interface CommitParticipant {

        /**
         * @return the name of the participant, unique among the participants of the engine. It may contain letters, digits,
         *         {@code _} and {@code -}, and it is part of the keys of the checkpoint in the offsets, so it should not change.
         */
        String name();

        /**
         * Called before the engine stores the offsets of a commit. The participant should complete the writes of the records it
         * received so far, since the commit stores the offsets of all the records marked as processed before it started.
         *
         * @param commitId the number of the commit, as {@link CommittedOffsets#id()} tells it if the commit succeeds. A commit that
         *            fails keeps its number for the next attempt.
         * @return the checkpoint to store with the offsets, or empty to store again the one stored before. An empty map removes
         *         it. The values must be strings, numbers or booleans, since the offset stores accept only these in an offset.
         * @throws Exception if the participant cannot prepare the commit; the engine stores nothing
         */
        Optional<Map<String, ?>> prepare(long commitId) throws Exception;

        /**
         * Called after the engine stored the offsets and the checkpoints of a commit.
         *
         * @param committed the offsets that the commit stored, without the checkpoints
         */
        void committed(CommittedOffsets committed);

        /**
         * Called when a commit fails after {@link #prepare(long)} returned, and on a {@link TransactionalCommitParticipant} also when
         * its own {@code prepare} throws. The engine keeps the offsets of the commit for the next one, and drops the checkpoint that
         * {@code prepare} returned. When the store did not answer in time, it may still write the offsets with the checkpoint, so
         * the participant must not assume that they were not stored.
         *
         * @param commitId the number of the commit
         * @param cause the failure
         */
        void aborted(long commitId, Throwable cause);

        /**
         * Called when the connector reads the stored offset of a source partition that has a checkpoint of this participant,
         * once for each partition, before the records of the partition are passed to the consumer. An exception thrown by this
         * method is thrown to the connector, from the read of the offset.
         *
         * @param sourcePartition the source partition
         * @param checkpoint the checkpoint stored with its offset
         */
        void restored(Map<String, ?> sourcePartition, Map<String, ?> checkpoint);
    }

    /**
     * A {@link CommitParticipant} that writes its data in a transaction, in which the offset store can write the offsets too, so
     * that the data and the offsets are stored together or not at all. The offset store must be able to join a transaction of
     * {@link #transactionType()}, otherwise the engine fails to start. An engine accepts at most one transactional participant.
     * <p>
     * A commit with a transactional participant runs these steps, while the engine holds the lock that serializes the commits:
     * <ol>
     * <li>The engine calls {@link #prepare(long)} on each participant. The transactional one writes the data it received so far
     * in its open transaction, without committing it.</li>
     * <li>The offset store writes the offsets, with the checkpoints of the participants, in {@link #transaction(long)}.</li>
     * <li>The engine calls {@link #commit(long)}, which commits the data and the offsets together.</li>
     * <li>The engine tells the connector that the offsets are stored, and calls {@link #committed(CommittedOffsets)} on each
     * participant.</li>
     * </ol>
     * If a step before {@link #commit(long)} fails, or {@code commit} fails, the engine calls {@link #aborted(long, Throwable)}, in
     * which the participant aborts its transaction if it is still open. The data and the offsets of the transaction are then
     * stored together or not at all, and the engine cannot tell which, so it does not commit again: it fails, and when it starts
     * again, the connector resumes from the offsets that are stored.
     *
     * @param <T> the type of the transaction
     */
    @Incubating
    interface TransactionalCommitParticipant<T> extends CommitParticipant {

        /**
         * @return the type of the transaction of the participant, which the offset store must be able to join
         */
        Class<T> transactionType();

        /**
         * Called after {@link #prepare(long)} returned.
         *
         * @param commitId the number of the commit
         * @return the open transaction that holds the data written since the last commit, never null
         */
        T transaction(long commitId);

        /**
         * Commits the transaction, with the data and the offsets the offset store wrote in it. If it throws, the engine calls
         * {@link #aborted(long, Throwable)}. The engine waits for it without a limit, while it holds the commit lock, so the
         * participant bounds it with the timeouts of its destination.
         *
         * @param commitId the number of the commit
         * @throws Exception if the transaction could not be committed
         */
        void commit(long commitId) throws Exception;
    }

    /**
     * Contract passed to {@link ChangeConsumer}s, allowing them to commit single records as they have been processed
     * and to signal that offsets may be flushed eventually.
     */
    interface RecordCommitter<R> {

        /**
         * Marks a single record as processed, must be called for each
         * record.
         *
         * @param record the record to commit
         */
        void markProcessed(R record) throws InterruptedException;

        /**
         * Marks a batch as finished, this may result in committing offsets/flushing
         * data.
         * <p>
         * Should be called when a batch of records is finished being processed.
         */
        void markBatchFinished() throws InterruptedException;

        /**
         * Marks a record with updated source offsets as processed.
         *
         * @param record the record to commit
         * @param sourceOffsets the source offsets to update the record with
         */
        void markProcessed(R record, Offsets sourceOffsets) throws InterruptedException;

        /**
         * Builds a new instance of an object implementing the {@link Offsets} contract.
         *
         * @return the object implementing the {@link Offsets} contract
         */
        Offsets buildOffsets();
    }

    /**
     * Contract that should be passed to {@link RecordCommitter#markProcessed(Object, Offsets)} for marking a record
     * as processed with updated offsets.
     */
    interface Offsets {

        /**
         * Associates a key with a specific value, overwrites the value if the key is already present.
         *
         * @param key key with which to associate the value
         * @param value value to be associated with the key
         */
        void set(String key, Object value);
    }

    /**
     * A contract invoked by the embedded engine when it has received a batch of change records to be processed. Allows
     * to process multiple records in one go, acknowledging their processing once that's done.
     */
    interface ChangeConsumer<R> {

        /**
         * Handles a batch of records, calling the {@link RecordCommitter#markProcessed(Object)}
         * for each record and {@link RecordCommitter#markBatchFinished()} when this batch is finished.
         * @param records the records to be processed
         * @param committer the committer that indicates to the system that we are finished
         */
        void handleBatch(List<R> records, RecordCommitter<R> committer) throws InterruptedException;

        /**
         * Controls whether the change consumer supports processing of tombstone events.
         *
         * @return true if the change consumer supports tombstone events; otherwise false.  The default is true.
         */
        default boolean supportsTombstoneEvents() {
            return true;
        }
    }

    /**
     * A strategy that determines whether the engine should stop processing after evaluating a given context.
     * The strategy is expressed as a {@link Predicate}: returning {@code true} signals that the shutdown
     * condition has been met and the engine should initiate its stop sequence.
     *
     *
     * @param <R> the type of context passed to the predicate; typically {@link Shutdown.ShutdownContext}
     * @see Shutdown
     * @see Shutdown.ShutdownContext
     */
    @Incubating
    interface ShutdownStrategy<R> extends Predicate<R> {
    }

    /**
     * A record representing signal sent to the engine via {@link DebeziumEngine.Signaler}.
     * @param id the unique identifier of the signal sent, usually UUID, can be used for deduplication
     * @param type the unique logical name of the code executing the signal
     * @param data  the data in JSON format that are passed to the signal code
     * @param additionalData additional data which might be required by  specific signal types
     */
    @Incubating
    record Signal(String id, String type, String data, Map<String, Object> additionalData) {
    }

    /**
     * Signaler defines the contract for sending signals to connector tasks.
     */
    @Incubating
    interface Signaler {

        /**
         * Send a signal to the connector.
         *
         * @param signal the signal to send
         */
        void signal(Signal signal);
    }

    /**
     * Defines the shutdown behaviour of the engine by pairing two optional {@link ShutdownStrategy strategies}:
     * one evaluated <em>before</em> a record is handed to the consumer and one evaluated <em>after</em>.
     *
     * <p>When either strategy's {@link ShutdownStrategy#test(Object)} returns {@code true}, the engine
     * initiates its stop sequence. Each record passed to the engine is wrapped in a {@link ShutdownContext}
     * that gives the strategy access to the record itself and to the engine's connector configuration.
     *
     * <p>Use {@code io.debezium.embedded.async.DebeziumShutdown.Builder} to construct instances.
     *
     * @param <R> the record type produced by the engine
     * @see ShutdownStrategy
     * @see ShutdownContext
     * @see Builder#shutdown(Shutdown)
     */
    @Incubating
    interface Shutdown<R> {

        /**
         * Returns the strategy to be evaluated <em>before</em> each record is handed to the consumer.
         *
         * <p>When this strategy signals shutdown, the current record is <em>not</em> forwarded to the
         * consumer. May return {@code null} to indicate that no pre-consumer shutdown check is required.
         *
         * @return the pre-consumer shutdown strategy, or {@code null} if none
         */
        ShutdownStrategy<ShutdownContext<R>> before();

        /**
         * Returns the strategy to be evaluated <em>after</em> each record has been processed by the consumer.
         *
         * <p>When this strategy signals shutdown, the engine starts its stop sequence after the consumer
         * has finished handling the triggering record. May return {@code null} to indicate that no
         * post-consumer shutdown check is required.
         *
         * @return the post-consumer shutdown strategy, or {@code null} if none
         */
        ShutdownStrategy<ShutdownContext<R>> after();

        /**
         * Provides the contextual information available to a {@link ShutdownStrategy} when it evaluates
         * whether the engine should stop.
         *
         * @param <R> the record type produced by the engine
         */
        @Incubating
        interface ShutdownContext<R> {

            /**
             * Returns the value of the named connector configuration property.
             *
             * @param key the configuration property name; never null
             * @return an {@link Optional} containing the property value, or empty if the key is not present
             */
            Optional<String> configuration(String key);

            /**
             * Returns the record that triggered this shutdown evaluation.
             *
             * @return the current record; never null
             */
            R record();
        }
    }

    /**
     * A builder to set up and create {@link DebeziumEngine} instances.
     */
    interface Builder<R> {

        /**
         * Call the specified function for every {@link SourceRecord data change event} read from the source database.
         * This method must be called with a non-null consumer.
         *
         * @param consumer the consumer function
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> notifying(Consumer<R> consumer);

        /**
         * Pass a custom ChangeConsumer override the default implementation,
         * this allows for more complex handling of records for batch and async handling
         *
         * @param handler the consumer function
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> notifying(ChangeConsumer<R> handler);

        /**
         * Configure an optional {@link Shutdown} policy that allows the engine to stop automatically
         * based on record-level conditions, without requiring an external {@link DebeziumEngine#close()} call.
         *
         * <p>The policy is evaluated for every record: the {@link Shutdown#before() before} strategy
         * is tested before the record reaches the consumer, and the {@link Shutdown#after() after}
         * strategy is tested after the consumer has processed it.
         *
         *
         * @param shutdown the shutdown policy; may be null to disable record-driven shutdown
         */
        default Builder<R> shutdown(Shutdown<R> shutdown) {
            throw new UnsupportedOperationException("the shutdown API is not supported");
        }

        /**
         * Use the specified configuration for the connector. The configuration is assumed to already be valid.
         *
         * @param config the configuration
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(Properties config);

        /**
         * Use the specified class loader to find all necessary classes. Passing <code>null</code> or not calling this method
         * results in the connector using this class's class loader.
         *
         * @param classLoader the class loader
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(ClassLoader classLoader);

        /**
         * Use the specified clock when needing to determine the current time. Passing <code>null</code> or not calling this
         * method results in the connector using the {@link Clock#system() system clock}.
         *
         * @param clock the clock
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(Clock clock);

        /**
         * When the engine's {@link DebeziumEngine#run()} method completes, call the supplied function with the results.
         *
         * @param completionCallback the callback function; may be null if errors should be written to the log
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(CompletionCallback completionCallback);

        /**
         * During the engine's {@link DebeziumEngine#run()} method, call the supplied the supplied function at different
         * stages according to the completion state of each component running within the engine (connectors, tasks etc)
         *
         * @param connectorCallback the callback function; may be null
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(ConnectorCallback connectorCallback);

        /**
         * During the engine's {@link DebeziumEngine#run()} method, decide when the offsets
         * should be committed into the {@link OffsetBackingStore}.
         * @param policy
         * @return this builder object so methods can be chained together; never null
         */
        Builder<R> using(OffsetCommitPolicy policy);

        /**
         * Register a {@link CommitParticipant} that takes part in the offset commits of the engine. Call it once for each
         * participant; the engine calls them in the order they were registered.
         *
         * @param participant the participant
         * @return this builder object so methods can be chained together; never null
         */
        default Builder<R> using(CommitParticipant participant) {
            throw new UnsupportedOperationException("commit participants are not supported");
        }

        /**
         * Build a new connector with the information previously supplied to this builder.
         *
         * @return the embedded connector; never null
         * @throws IllegalArgumentException if a {@link #using(Properties) configuration} or {@link #notifying(Consumer)
         *             consumer function} were not supplied before this method is called
         */
        DebeziumEngine<R> build();
    }

    /**
     * Obtain a new {@link Builder} instance that can be used to construct runnable {@link DebeziumEngine} instances.
     * The same format is used for key and the value of emitted change events.
     * <p>
     * Convenience method, equivalent to calling {@code create(KeyValueChangeEventFormat.of(MyFormat.class, MyFormat.class)}.
     *
     * @return the new builder; never null
     */
    static <T> Builder<ChangeEvent<T, T>> create(Class<? extends SerializationFormat<T>> format) {
        return create(format, format);
    }

    /**
     * Obtain a new {@link Builder} instance that can be used to construct runnable {@link DebeziumEngine} instances.
     * Different formats are used for key and the value of emitted change events.
     * <p>
     * Convenience method, equivalent to calling {@code create(KeyValueChangeEventFormat.of(MyKeyFormat.class, MyValueFormat.class)}.
     *
     * @return the new builder; never null
     */
    static <K, V> Builder<ChangeEvent<K, V>> create(Class<? extends SerializationFormat<K>> keyFormat,
                                                    Class<? extends SerializationFormat<V>> valueFormat) {

        return create(KeyValueChangeEventFormat.of(keyFormat, valueFormat));
    }

    /**
     * Obtain a new {@link Builder} instance that can be used to construct runnable {@link DebeziumEngine} instances.
     * Different formats are used for key, value, and headers of emitted change events.
     * <p>
     * Convenience method, equivalent to calling {@code create(KeyValueChangeEventFormat.of(MyKeyFormat.class, MyValueFormat.class, MyHeaderFormat.class)}.
     *
     * @return the new builder; never null
     */
    static <K, V, H> Builder<ChangeEvent<K, V>> create(Class<? extends SerializationFormat<K>> keyFormat,
                                                       Class<? extends SerializationFormat<V>> valueFormat,
                                                       Class<? extends SerializationFormat<H>> headerFormat) {
        return create(KeyValueHeaderChangeEventFormat.of(keyFormat, valueFormat, headerFormat));
    }

    static <K, V, H> Builder<ChangeEvent<K, V>> create(Class<? extends SerializationFormat<K>> keyFormat,
                                                       Class<? extends SerializationFormat<V>> valueFormat,
                                                       Class<? extends SerializationFormat<H>> headerFormat,
                                                       String builderFactory) {
        return create(KeyValueHeaderChangeEventFormat.of(keyFormat, valueFormat, headerFormat), builderFactory);
    }

    static <S, T, K extends SerializationFormat<S>, V extends SerializationFormat<T>> Builder<ChangeEvent<S, T>> create(KeyValueChangeEventFormat<K, V> format) {
        final BuilderFactory builder = determineBuilderFactory();
        return builder.builder(format);
    }

    static <S, T, U, K extends SerializationFormat<S>, V extends SerializationFormat<T>, H extends SerializationFormat<U>> Builder<ChangeEvent<S, T>> create(KeyValueHeaderChangeEventFormat<K, V, H> format) {
        final BuilderFactory builder = determineBuilderFactory();
        return builder.builder(format);
    }

    static <S, T, U, K extends SerializationFormat<S>, V extends SerializationFormat<T>, H extends SerializationFormat<U>> Builder<ChangeEvent<S, T>> create(KeyValueHeaderChangeEventFormat<K, V, H> format,
                                                                                                                                                             String builderFactory) {
        final BuilderFactory builder = determineBuilderFactory(builderFactory);
        return builder.builder(format);
    }

    /**
     * Obtain a new {@link Builder} instance that can be used to construct runnable {@link DebeziumEngine} instances.
     * Emitted change events encapsulate both key and value.
     *
     * @return the new builder; never null
     */
    static <T, V extends SerializationFormat<T>> Builder<RecordChangeEvent<T>> create(ChangeEventFormat<V> format) {
        final BuilderFactory builder = determineBuilderFactory();
        return builder.builder(format);
    }

    private static BuilderFactory determineBuilderFactory() {
        return determineBuilderFactory("io.debezium.embedded.async.ConvertingAsyncEngineBuilderFactory");
    }

    private static BuilderFactory determineBuilderFactory(String builderFactory) {
        if (builderFactory == null || builderFactory.isBlank()) {
            return determineBuilderFactory();
        }

        final ServiceLoader<BuilderFactory> loader = ServiceLoader.load(BuilderFactory.class);
        final Iterator<BuilderFactory> iterator = loader.iterator();
        if (!iterator.hasNext()) {
            throw new DebeziumException("No implementation of Debezium engine builder was found");
        }
        BuilderFactory builder;
        while (iterator.hasNext()) {
            builder = iterator.next();
            if (builder.getClass().getName().equalsIgnoreCase(builderFactory)) {
                return builder;
            }
        }
        throw new DebeziumException(String.format("No builder factory '%s' found.", builderFactory));
    }

    /**
     * Internal contract between the API and implementation, for bootstrapping the latter.
     * Not intended for direct usage by application code.
     */
    interface BuilderFactory {

        /**
         * Prescribe the output format used by the {@link DebeziumEngine}.
         * Usually called by {@link DebeziumEngine#create}.
         * @param format
         * @return this builder object so methods can be chained together; never null
         */
        <T, V extends SerializationFormat<T>> Builder<RecordChangeEvent<T>> builder(ChangeEventFormat<V> format);

        /**
         * Prescribe the output format used by the {@link DebeziumEngine}.
         * Usually called by {@link DebeziumEngine#create}.
         * @param format
         * @return this builder object so methods can be chained together; never null
         */
        <S, T, K extends SerializationFormat<S>, V extends SerializationFormat<T>> Builder<ChangeEvent<S, T>> builder(KeyValueChangeEventFormat<K, V> format);

        /**
         * Prescribe the output and header formats to be used by the {@link DebeziumEngine}.
         * Usually called by {@link DebeziumEngine#create}.
         * @param format
         * @return this builder object so methods can be chained together; never null
         */
        default <S, T, U, K extends SerializationFormat<S>, V extends SerializationFormat<T>, H extends SerializationFormat<U>> Builder<ChangeEvent<S, T>> builder(KeyValueHeaderChangeEventFormat<K, V, H> format) {
            throw new UnsupportedOperationException("Method must be implemented in order to support headers");
        }
    }
}
