/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.base;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.util.LoggingContext;

// Warning: These tests require average processing speed to pass.
// Therefore, if the processing speed is below the buffer included in the tests, they may fail.
public class ChangeEventQueueTest {

    private static final DataChangeEvent EVENT = getDataChangeEvent();
    private static final String ASSERTION_MESSAGE = """
            Expected the total number of events read to be %d , but was %d.
            These tests require average processing speed to pass.
            Therefore, if the processing speed is below the buffer included in the tests, they may fail.""";

    static Stream<Arguments> data() {
        int[] writers = { 1, 2, 4, 8, 16 };
        int[] readers = { 1, 2, 4, 8, 16 };
        int totalEvents = 1_000_000;

        return java.util.Arrays.stream(writers).boxed()
                .flatMap(writer -> java.util.Arrays.stream(readers).boxed()
                        .map(reader -> Arguments.of(writer, reader, totalEvents)));
    }

    static Stream<Arguments> pollWithDispatchData() {
        int[] writers = { 1, 2, 4, 8, 16 };
        int[] readers = { 1, 2, 4, 8, 16 };
        int totalEvents = 1_000;

        return java.util.Arrays.stream(writers).boxed()
                .flatMap(writer -> java.util.Arrays.stream(readers).boxed()
                        .map(reader -> Arguments.of(writer, reader, totalEvents)));
    }

    @ParameterizedTest(name = "{index}: testQueue({0} writers, {1} readers, {2} events)")
    @MethodSource("data")
    void shouldQueueAndPollMessages(int noOfWriters, int noOfReaders, int noOfEventsPerWriter) throws InterruptedException {
        long totalNoOfEvents = (long) noOfWriters * noOfEventsPerWriter;
        Thread[] writers = new Thread[noOfWriters];
        Thread[] readers = new Thread[noOfReaders];
        AtomicLong recordsRead = new AtomicLong();

        ChangeEventQueue<DataChangeEvent> queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .maxBatchSize(8192)
                .maxQueueSize(8192 * 2)
                .queueProvider(createDefaultQueueProvider(8192 * 2))
                .loggingContextSupplier(() -> LoggingContext.forConnector("a", "b", "c"))
                .pollInterval(Duration.ofMillis(500))
                .pollDispatchInterval(Duration.ofMillis(0))
                .build();

        for (int i = 0; i < noOfWriters; i++) {
            writers[i] = getWriter(queue, noOfEventsPerWriter);
        }
        for (int i = 0; i < noOfReaders; i++) {
            readers[i] = getReader(queue, totalNoOfEvents, recordsRead);
        }

        try {
            for (Thread thread : writers) {
                thread.start();
            }
            for (Thread thread : readers) {
                thread.start();
            }

            // 1_000_000 Events should write / read in about 1-2 seconds
            // At max, we can wait up to 10 seconds
            long maxWaitTimeout = TimeUnit.SECONDS.toMillis(10);

            for (Thread writer : writers) {
                writer.join(maxWaitTimeout);
            }
            for (Thread reader : readers) {
                reader.join(maxWaitTimeout);
            }
            assertEquals(totalNoOfEvents, recordsRead.get(), ASSERTION_MESSAGE.formatted(totalNoOfEvents, recordsRead.get()));
        }
        finally {
            for (Thread thread : writers) {
                thread.interrupt();
            }
            for (Thread thread : readers) {
                thread.interrupt();
            }
        }
    }

    @ParameterizedTest(name = "{index}: testQueue({0} writers, {1} readers, {2} events)")
    @MethodSource("pollWithDispatchData")
    void shouldPollMessagesAfterDispatchTimeout(int noOfWriters, int noOfReaders, int noOfEventsPerWriter) throws InterruptedException {
        long totalNoOfEvents = (long) noOfWriters * noOfEventsPerWriter;
        Thread[] writers = new Thread[noOfWriters];
        Thread[] readers = new Thread[noOfReaders];
        AtomicLong recordsRead = new AtomicLong();

        DefaultQueueProvider<DataChangeEvent> queueProvider = new DefaultQueueProvider<>();
        queueProvider.configure(java.util.Map.of(CommonConnectorConfig.MAX_QUEUE_SIZE.name(), String.valueOf(8192 * 2)));
        ChangeEventQueue<DataChangeEvent> queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .maxBatchSize(8192 * 2)
                .maxQueueSize(8192 * 2)
                .queueProvider(queueProvider)
                .loggingContextSupplier(() -> LoggingContext.forConnector("a", "b", "c"))
                .pollInterval(Duration.ofMillis(500))
                .pollDispatchInterval(Duration.ofMillis(1500))
                .build();

        for (int i = 0; i < noOfWriters; i++) {
            writers[i] = getWriter(queue, noOfEventsPerWriter);
        }
        for (int i = 0; i < noOfReaders; i++) {
            readers[i] = getReader(queue, totalNoOfEvents, recordsRead);
        }

        try {
            for (Thread thread : writers) {
                thread.start();
            }
            for (Thread thread : readers) {
                thread.start();
            }

            // 1_000 Events should be written/read in about 2 seconds ( dispatchInterval + pollInterval -> waiting for Queue to be full to complete batchSize)
            // After 3 seconds there should be no records read
            long maxWaitTimeout = TimeUnit.SECONDS.toMillis(3);
            long deadline = System.currentTimeMillis() + maxWaitTimeout;

            for (Thread writer : writers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    writer.join(remaining);
                }
            }
            for (Thread reader : readers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    reader.join(remaining);
                }
            }
            assertEquals(totalNoOfEvents, recordsRead.get(), ASSERTION_MESSAGE.formatted(totalNoOfEvents, recordsRead.get()));
        }
        finally {
            for (Thread thread : writers) {
                thread.interrupt();
            }
            for (Thread thread : readers) {
                thread.interrupt();
            }
        }
    }

    @ParameterizedTest(name = "{index}: testQueue({0} writers, {1} readers, {2} events)")
    @MethodSource("pollWithDispatchData")
    void shouldNotPollMessagesBeforeDispatchTimeout(int noOfWriters, int noOfReaders, int noOfEventsPerWriter) throws InterruptedException {
        long totalNoOfEvents = (long) noOfWriters * noOfEventsPerWriter;
        Thread[] writers = new Thread[noOfWriters];
        Thread[] readers = new Thread[noOfReaders];
        AtomicLong recordsRead = new AtomicLong();

        DefaultQueueProvider<DataChangeEvent> queueProvider = new DefaultQueueProvider<>();
        queueProvider.configure(java.util.Map.of(CommonConnectorConfig.MAX_QUEUE_SIZE.name(), String.valueOf(8192 * 2)));
        ChangeEventQueue<DataChangeEvent> queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .maxBatchSize(8192)
                .maxQueueSize(8192 * 2)
                .queueProvider(queueProvider)
                .loggingContextSupplier(() -> LoggingContext.forConnector("a", "b", "c"))
                .pollInterval(Duration.ofMillis(500))
                .pollDispatchInterval(Duration.ofMillis(4000))
                .build();

        for (int i = 0; i < noOfWriters; i++) {
            writers[i] = getWriter(queue, noOfEventsPerWriter);
        }
        for (int i = 0; i < noOfReaders; i++) {
            readers[i] = getReader(queue, totalNoOfEvents, recordsRead);
        }

        try {
            for (Thread thread : writers) {
                thread.start();
            }
            for (Thread thread : readers) {
                thread.start();
            }

            // No Event Should be read before 2 seconds
            long maxWaitTimeout = TimeUnit.SECONDS.toMillis(2);
            long deadline = System.currentTimeMillis() + maxWaitTimeout;

            for (Thread writer : writers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    writer.join(remaining);
                }
            }
            for (Thread reader : readers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    reader.join(remaining);
                }
            }
            assertEquals(0, recordsRead.get(), ASSERTION_MESSAGE.formatted(totalNoOfEvents, recordsRead.get()));
        }
        finally {
            for (Thread thread : writers) {
                thread.interrupt();
            }
            for (Thread thread : readers) {
                thread.interrupt();
            }
        }
    }

    @ParameterizedTest(name = "{index}: testQueue({0} writers, {1} readers, {2} events)")
    @MethodSource("pollWithDispatchData")
    void shouldPollMessagesBeforeDispatchTimeoutIfQueueFull(int noOfWriters, int noOfReaders, int noOfEventsPerWriter) throws InterruptedException {
        long totalNoOfEvents = (long) noOfWriters * noOfEventsPerWriter;
        Thread[] writers = new Thread[noOfWriters];
        Thread[] readers = new Thread[noOfReaders];
        AtomicLong recordsRead = new AtomicLong();

        DefaultQueueProvider<DataChangeEvent> queueProvider = new DefaultQueueProvider<>();
        queueProvider.configure(java.util.Map.of(CommonConnectorConfig.MAX_QUEUE_SIZE.name(), String.valueOf(1000)));
        ChangeEventQueue<DataChangeEvent> queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .maxBatchSize(1000)
                .maxQueueSize(1000)
                .queueProvider(queueProvider)
                .loggingContextSupplier(() -> LoggingContext.forConnector("a", "b", "c"))
                .pollInterval(Duration.ofMillis(500))
                .pollDispatchInterval(Duration.ofMillis(4000))
                .build();

        for (int i = 0; i < noOfWriters; i++) {
            writers[i] = getWriter(queue, noOfEventsPerWriter);
        }
        for (int i = 0; i < noOfReaders; i++) {
            readers[i] = getReader(queue, totalNoOfEvents, recordsRead);
        }

        try {
            for (Thread thread : writers) {
                thread.start();
            }
            for (Thread thread : readers) {
                thread.start();
            }

            // 1_000 Events should read/write in about 1-2 seconds. Ignoring dispatchInterval when Queue is Full.
            // After 2 seconds all records should be read
            long maxWaitTimeout = TimeUnit.SECONDS.toMillis(2);
            long deadline = System.currentTimeMillis() + maxWaitTimeout;

            for (Thread writer : writers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    writer.join(remaining);
                }
            }
            for (Thread reader : readers) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    reader.join(remaining);
                }
            }
            assertEquals(totalNoOfEvents, recordsRead.get(), ASSERTION_MESSAGE.formatted(totalNoOfEvents, recordsRead.get()));
        }
        finally {
            for (Thread thread : writers) {
                thread.interrupt();
            }
            for (Thread thread : readers) {
                thread.interrupt();
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#2758")
    void shouldReleaseBlockedProducerOnShutdown() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = createFullQueue();
        FutureTask<Void> enqueue = enqueueTask(queue);
        Thread producer = new Thread(enqueue);
        producer.start();

        // wait until the producer is blocked on the full queue
        await().until(() -> producer.getState() == Thread.State.TIMED_WAITING);

        queue.shutdown();

        assertRejected(enqueue);
    }

    @Test
    @FixFor("debezium/dbz#2758")
    void shouldRejectEveryRecordWhenFullAfterShutdown() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = createFullQueue();

        queue.shutdown();

        for (int i = 0; i < 3; i++) {
            FutureTask<Void> enqueue = enqueueTask(queue);
            new Thread(enqueue).start();
            assertRejected(enqueue);
        }
        assertThat(queue.poll()).as("records queued before the shutdown are kept").hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#2758")
    void shouldAcceptRecordsWhenNotFullAfterShutdown() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = createQueue();

        queue.shutdown();
        queue.enqueue(EVENT);
        queue.enqueue(EVENT);

        assertThat(queue.poll()).hasSize(2);
    }

    /** Creates a queue for two records. The long poll interval ensures that only a signal can wake a blocked producer. */
    private static ChangeEventQueue<DataChangeEvent> createQueue() {
        return new ChangeEventQueue.Builder<DataChangeEvent>()
                .maxBatchSize(2)
                .maxQueueSize(2)
                .pollInterval(Duration.ofSeconds(30))
                .loggingContextSupplier(() -> LoggingContext.forConnector("a", "b", "c"))
                .build();
    }

    private static ChangeEventQueue<DataChangeEvent> createFullQueue() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = createQueue();
        queue.enqueue(EVENT);
        queue.enqueue(EVENT);
        return queue;
    }

    private static FutureTask<Void> enqueueTask(ChangeEventQueue<DataChangeEvent> queue) {
        return new FutureTask<>(() -> {
            queue.enqueue(EVENT);
            return null;
        });
    }

    /** Fails if the producer is still blocked after 5 seconds, or if its record was accepted. */
    private static void assertRejected(FutureTask<Void> enqueue) {
        assertThatThrownBy(() -> enqueue.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(ChangeEventQueueShutdownException.class);
    }

    private static Thread getWriter(ChangeEventQueue<DataChangeEvent> queue, int noOfEvents) {
        return new Thread(() -> {
            for (int i = 0; i < noOfEvents; i++) {
                try {
                    queue.enqueue(EVENT);
                }
                catch (InterruptedException ex) {
                    break;
                }
            }
        });
    }

    private static Thread getReader(ChangeEventQueue<DataChangeEvent> queue, long totalNoOfEvents, AtomicLong recordsRead) {
        return new Thread(() -> {
            while (recordsRead.get() < totalNoOfEvents) {
                try {
                    recordsRead.addAndGet(queue.poll().size());
                }
                catch (InterruptedException ex) {
                    break;
                }
            }
        });
    }

    private static DefaultQueueProvider<DataChangeEvent> createDefaultQueueProvider(int maxQueueSize) {
        DefaultQueueProvider<DataChangeEvent> provider = new DefaultQueueProvider<>();
        provider.configure(java.util.Map.of("max.queue.size", String.valueOf(maxQueueSize)));
        return provider;
    }

    private static DataChangeEvent getDataChangeEvent() {
        Schema valueSchema = SchemaBuilder.struct().field("cdc", Schema.STRING_SCHEMA).build();
        return new DataChangeEvent(new SourceRecord(java.util.Collections.emptyMap(), java.util.Collections.emptyMap(), "dummy",
                valueSchema, new Struct(valueSchema).put("cdc", "Change Data Capture Even via Debezium")));
    }

}
