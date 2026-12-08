/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.connector.simple.SimpleSourceConnector;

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
}
