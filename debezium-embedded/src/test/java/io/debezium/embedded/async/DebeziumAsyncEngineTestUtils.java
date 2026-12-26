/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.config.Configuration;
import io.debezium.connector.simple.SimpleSourceConnector;
import io.debezium.engine.DebeziumEngine;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.storage.kafka.offset.KafkaFileOffsetProvider;
import io.debezium.storage.kafka.offset.TransactionalFileOffsetStoreProvider.Transaction;

/**
 * Utility classes and functions useful for testing implementations of {@link DebeziumEngine}.
 */
public class DebeziumAsyncEngineTestUtils {
    public static class InterruptedConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return InterruptedTask.class;
        }
    }

    public static class InterruptedTask extends SimpleSourceConnector.SimpleConnectorTask {

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            throw new InterruptedException();
        }
    }

    public static class NoOpConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return NoOpTask.class;
        }
    }

    public static class NoOpTask extends SimpleSourceConnector.SimpleConnectorTask {

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            return new ArrayList<SourceRecord>();
        }
    }

    public static class MultiTaskSimpleSourceConnector extends SimpleSourceConnector {

        private Map<String, String> config;

        @Override
        public void start(Map<String, String> props) {
            config = props;
        }

        @Override
        public List<Map<String, String>> taskConfigs(int maxTasks) {
            List<Map<String, String>> configs = new ArrayList<>();
            for (int i = 0; i < maxTasks; i++) {
                configs.add(config);
            }
            return configs;
        }
    }

    /**
     * Runs its tasks on partitions of their own, {@code task-1}, {@code task-2}, and so on.
     */
    public static class MultiPartitionSimpleSourceConnector extends MultiTaskSimpleSourceConnector {

        @Override
        public List<Map<String, String>> taskConfigs(int maxTasks) {
            final List<Map<String, String>> configs = new ArrayList<>();
            for (Map<String, String> config : super.taskConfigs(maxTasks)) {
                final Map<String, String> taskConfig = new HashMap<>(config);
                taskConfig.put(SimpleSourceConnector.PARTITION_NAME, "task-" + (configs.size() + 1));
                configs.add(taskConfig);
            }
            return configs;
        }
    }

    public static class AlmostRandomlyFailingDuringStartConnector extends MultiTaskSimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return AlmostRandomlyFailingDuringStartTask.class;
        }
    }

    public static class AlmostRandomlyFailingDuringStartTask extends SimpleSourceConnector.SimpleConnectorTask {

        private static final AtomicInteger taskCounter = new AtomicInteger(0);

        Random rand = new Random();

        @Override
        public void start(Map<String, String> props) {
            boolean shouldFail = rand.nextBoolean();
            int taskCount = taskCounter.incrementAndGet();

            // Ensure at least one task starts and one fails, see also DBZ-7535.
            if (taskCount == 1) {
                shouldFail = false;
            }
            if (taskCount == 2) {
                shouldFail = true;
            }

            if (shouldFail) {
                try {
                    // Give other tasks chance to start
                    Thread.sleep(100);
                }
                catch (InterruptedException e) {
                    throw new IllegalStateException("Unexpected interrupted exception");
                }
                throw new IllegalStateException("Exception during start of the task");
            }
        }
    }

    public static class StopTrackingConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return StopTrackingTask.class;
        }
    }

    public static class StopTrackingTask extends SimpleSourceConnector.SimpleConnectorTask {

        public static final AtomicBoolean stopInvoked = new AtomicBoolean(false);

        @Override
        public void stop() {
            stopInvoked.set(true);
            super.stop();
        }
    }

    public static class OffsetTrackingConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return OffsetTrackingTask.class;
        }
    }

    public static class OffsetTrackingTask extends SimpleSourceConnector.SimpleConnectorTask {

        public static final AtomicLong storedOffset = new AtomicLong();
        public static final AtomicLong processedOffset = new AtomicLong();
        public static final AtomicBoolean stopInvoked = new AtomicBoolean(false);

        private volatile SourceRecord lastProcessed;

        @Override
        public void commitRecord(SourceRecord record, RecordMetadata metadata) {
            lastProcessed = record;
        }

        @Override
        public void stop() {
            stopInvoked.set(true);
            processedOffset.set(id(lastProcessed.sourceOffset()));
            storedOffset.set(id(context.offsetStorageReader().offset(lastProcessed.sourcePartition())));
            super.stop();
        }

        private static long id(Map<String, ?> offset) {
            return offset == null ? 0 : ((Number) offset.get("id")).longValue();
        }
    }

    /**
     * Reads the offset of a partition as the file offset store holds it, with the checkpoints of the commit participants.
     */
    public static Map<String, Object> storedOffset(Path file, String engineName, Map<String, ?> partition) {
        final OffsetStore store = fileOffsetStore(file);
        try {
            return store.createReader(engineName).offset(partition);
        }
        finally {
            store.stop();
        }
    }

    public static OffsetStore fileOffsetStore(Path file) {
        final OffsetStore store = new KafkaFileOffsetProvider().create();
        store.configure(Configuration.create().with(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, file.toString()).build());
        store.start();
        return store;
    }

    /**
     * Records the calls of the engine in a list shared by the participants, as {@code "<method> <name> <commit id>"}.
     */
    public static class RecordingCommitParticipant implements DebeziumEngine.CommitParticipant {

        @FunctionalInterface
        public interface Prepare {
            Optional<Map<String, ?>> prepare(long commitId) throws Exception;
        }

        protected final String name;
        protected final List<String> calls;
        private final Prepare prepare;
        public final List<DebeziumEngine.CommittedOffsets> commits = new CopyOnWriteArrayList<>();
        public final Map<Map<String, ?>, Map<String, ?>> restored = new ConcurrentHashMap<>();

        public RecordingCommitParticipant(String name, List<String> calls, Prepare prepare) {
            this.name = name;
            this.calls = calls;
            this.prepare = prepare;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Optional<Map<String, ?>> prepare(long commitId) throws Exception {
            calls.add("prepare " + name + " " + commitId);
            return prepare.prepare(commitId);
        }

        @Override
        public void committed(DebeziumEngine.CommittedOffsets committed) {
            calls.add("committed " + name + " " + committed.id());
            commits.add(committed);
        }

        @Override
        public void aborted(long commitId, Throwable cause) {
            calls.add("aborted " + name + " " + commitId);
        }

        @Override
        public void restored(Map<String, ?> sourcePartition, Map<String, ?> checkpoint) {
            calls.add("restored " + name);
            restored.put(sourcePartition, checkpoint);
        }
    }

    /**
     * A transactional participant that writes the records it receives in a {@link Transaction}, and records its calls as
     * {@link RecordingCommitParticipant} does, with {@code "transaction <name> <commit id>"} and {@code "commit <name> <commit id>"}.
     */
    public static class RecordingTransactionalCommitParticipant extends RecordingCommitParticipant
            implements DebeziumEngine.TransactionalCommitParticipant<Transaction> {

        @FunctionalInterface
        public interface Commit {
            void commit(long commitId, Transaction transaction) throws Exception;
        }

        private final Commit commit;
        private final List<Object> open = new ArrayList<>();
        private Transaction transaction = new Transaction();
        public final List<Object> committedData = new CopyOnWriteArrayList<>();
        public final List<Transaction> aborted = new CopyOnWriteArrayList<>();

        public RecordingTransactionalCommitParticipant(String name, List<String> calls, Prepare prepare, Commit commit) {
            super(name, calls, prepare);
            this.commit = commit;
        }

        public synchronized void write(Object data) {
            open.add(data);
        }

        @Override
        public Class<Transaction> transactionType() {
            return Transaction.class;
        }

        @Override
        public synchronized Transaction transaction(long commitId) {
            calls.add("transaction " + name + " " + commitId);
            return transaction;
        }

        @Override
        public synchronized void commit(long commitId) throws Exception {
            calls.add("commit " + name + " " + commitId);
            commit.commit(commitId, transaction);
            committedData.addAll(open);
            open.clear();
            transaction = new Transaction();
        }

        @Override
        public synchronized void aborted(long commitId, Throwable cause) {
            super.aborted(commitId, cause);
            transaction.abort();
            aborted.add(transaction);
            open.clear();
            transaction = new Transaction();
        }
    }
}
