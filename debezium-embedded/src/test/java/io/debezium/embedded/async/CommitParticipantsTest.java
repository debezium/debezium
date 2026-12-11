/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.RecordingCommitParticipant;
import io.debezium.embedded.async.DebeziumAsyncEngineTestUtils.RecordingTransactionalCommitParticipant;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.storage.kafka.offset.KafkaFileOffsetProvider;
import io.debezium.storage.kafka.offset.TransactionalFileOffsetStoreProvider;
import io.debezium.util.Testing;

class CommitParticipantsTest {

    private static final Path OFFSET_STORE_PATH = Testing.Files.createTestingPath("commit-participants-offsets.txt").toAbsolutePath();
    private static final String ENGINE = "engine";
    private static final Map<String, String> PARTITION_A = Map.of("server", "a");
    private static final Map<String, String> PARTITION_B = Map.of("server", "b");

    private final List<String> calls = new CopyOnWriteArrayList<>();

    @BeforeEach
    void deleteOffsets() throws IOException {
        Testing.Files.delete(OFFSET_STORE_PATH);
        Files.createDirectories(OFFSET_STORE_PATH.getParent());
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void abortsThePreparedParticipantsWhenOneFailsToPrepare() {
        final Exception failure = new IllegalStateException("Cannot prepare");
        final CommitParticipants participants = new CommitParticipants(List.of(
                new RecordingCommitParticipant("a", calls, id -> Optional.of(Map.of("n", 1))),
                new RecordingCommitParticipant("b", calls, id -> {
                    throw failure;
                }),
                new RecordingCommitParticipant("c", calls, id -> Optional.empty())), Optional.empty());

        assertThatThrownBy(() -> participants.prepare(1)).isSameAs(failure);
        assertThat(calls).containsExactly("prepare a 1", "prepare b 1", "aborted a 1");
        // The checkpoint of the aborted commit is not stored by the next one.
        assertThat(participants.checkpointed(PARTITION_A, Map.of("id", 1))).isEqualTo(Map.of("id", 1));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void storesTheNewestCheckpointOfEachParticipantWithEveryOffset() throws Exception {
        final List<Optional<Map<String, ?>>> checkpoints = new CopyOnWriteArrayList<>(List.of(
                Optional.of(Map.of("n", 2)), Optional.of(Map.of("n", 3)), Optional.empty(), Optional.of(Map.of())));
        final CommitParticipants participants = new CommitParticipants(List.of(
                new RecordingCommitParticipant("a", calls, id -> checkpoints.remove(0)),
                new RecordingCommitParticipant("b", calls, id -> Optional.empty())), Optional.empty());
        participants.restoring(storedReader(Map.<Map<String, ?>, Map<String, ?>> of(PARTITION_A, Map.of("id", 1, "__debezium.commit.a.n", 1)))).offset(PARTITION_A);

        // Before a commit stores a checkpoint, the one read at start is kept for its partition.
        assertThat(participants.checkpointed(PARTITION_A, Map.of("id", 2))).isEqualTo(Map.of("id", 2, "__debezium.commit.a.n", 1));
        assertThat(participants.checkpointed(PARTITION_B, Map.of("id", 7))).isEqualTo(Map.of("id", 7));

        participants.prepare(1);
        assertThat(participants.checkpointed(PARTITION_A, Map.of("id", 2))).isEqualTo(Map.of("id", 2, "__debezium.commit.a.n", 2));
        participants.aborted(1, new IllegalStateException("The flush failed"));
        assertThat(participants.checkpointed(PARTITION_A, Map.of("id", 2))).isEqualTo(Map.of("id", 2, "__debezium.commit.a.n", 1));

        participants.prepare(1);
        participants.committed(new TestCommittedOffsets(1));
        // A commit for which the participant returns no checkpoint stores the last one, for every partition.
        participants.prepare(2);
        assertThat(participants.checkpointed(PARTITION_B, Map.of("id", 8))).isEqualTo(Map.of("id", 8, "__debezium.commit.a.n", 3));
        participants.committed(new TestCommittedOffsets(2));

        // An empty checkpoint removes it.
        participants.prepare(3);
        assertThat(participants.checkpointed(PARTITION_A, Map.of("id", 3))).isEqualTo(Map.of("id", 3));
        assertThat(calls).containsExactly("restored a",
                "prepare a 1", "prepare b 1", "aborted a 1", "aborted b 1",
                "prepare a 1", "prepare b 1", "committed a 1", "committed b 1",
                "prepare a 2", "prepare b 2", "committed a 2", "committed b 2",
                "prepare a 3", "prepare b 3");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void removesTheCheckpointsFromTheOffsetsReadAfterAReload() throws Exception {
        final RecordingCommitParticipant sink = new RecordingCommitParticipant("sink", calls, id -> Optional.of(Map.of("written", 3L)));
        final CommitParticipants writing = new CommitParticipants(List.of(sink), Optional.empty());
        writing.prepare(1);
        final OffsetStore store = DebeziumAsyncEngineTestUtils.fileOffsetStore(OFFSET_STORE_PATH);
        try {
            final OffsetStorageWriter writer = store.createWriter(ENGINE);
            writer.offset(PARTITION_A, writing.checkpointed(PARTITION_A, Map.of("position", 5L)));
            assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
            writer.doFlush(null).get(10, TimeUnit.SECONDS);
        }
        finally {
            store.stop();
        }
        assertThat(DebeziumAsyncEngineTestUtils.storedOffset(OFFSET_STORE_PATH, ENGINE, PARTITION_A))
                .isEqualTo(Map.of("position", 5L, "__debezium.commit.sink.written", 3L));

        final RecordingCommitParticipant restarted = new RecordingCommitParticipant("sink", calls, id -> Optional.empty());
        final OffsetStore reloaded = DebeziumAsyncEngineTestUtils.fileOffsetStore(OFFSET_STORE_PATH);
        try {
            final OffsetStorageReader reader = new CommitParticipants(List.of(restarted), Optional.empty()).restoring(reloaded.createReader(ENGINE));
            assertThat(reader.offset(PARTITION_A)).isEqualTo(Map.of("position", 5L));
            assertThat(reader.offsets(List.of(PARTITION_A, PARTITION_B))).containsEntry(PARTITION_A, Map.of("position", 5L));
        }
        finally {
            reloaded.stop();
        }
        // Restored once, although the connector read the offset twice.
        assertThat(restarted.restored).isEqualTo(Map.of(PARTITION_A, Map.of("written", 3L)));
        assertThat(calls).containsExactly("prepare sink 1", "restored sink");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void rejectsNamesThatCannotBeTold() {
        assertThatThrownBy(() -> new CommitParticipants(List.of(new RecordingCommitParticipant("a.b", calls, id -> Optional.empty())), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CommitParticipants(List.of(
                new RecordingCommitParticipant("a", calls, id -> Optional.empty()),
                new RecordingCommitParticipant("a", calls, id -> Optional.empty())), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static OffsetStorageReader storedReader(Map<Map<String, ?>, Map<String, ?>> stored) {
        return new OffsetStorageReader() {
            @Override
            public <T> Map<String, Object> offset(Map<String, T> partition) {
                return new HashMap<>(stored.get(partition));
            }

            @Override
            public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                throw new UnsupportedOperationException();
            }
        };
    }

    private record TestCommittedOffsets(long id) implements CommittedOffsets {
        @Override
        public Map<Map<String, ?>, Map<String, ?>> offsets() {
            return Map.of();
        }
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void acceptsOneTransactionalParticipantWithAStoreThatCanJoinItsTransaction() {
        final RecordingTransactionalCommitParticipant sink = transactional("sink", id -> Optional.empty());

        assertThatThrownBy(() -> new CommitParticipants(List.of(sink, transactional("other", id -> Optional.empty())), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only one transactional commit participant");

        final CommitParticipants participants = new CommitParticipants(List.of(sink), Optional.empty());
        assertThatThrownBy(() -> participants.checkOffsetStore(new KafkaFileOffsetProvider().create()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot write the offsets in a transaction");
        participants.checkOffsetStore(new TransactionalFileOffsetStoreProvider().create());

        final CommitParticipants otherType = new CommitParticipants(List.of(new RecordingTransactionalCommitParticipant("sink", calls,
                id -> Optional.empty(), (id, transaction) -> transaction.commit()) {
            @Override
            @SuppressWarnings({ "unchecked", "rawtypes" })
            public Class transactionType() {
                return String.class;
            }
        }), Optional.empty());
        assertThatThrownBy(() -> otherType.checkOffsetStore(new TransactionalFileOffsetStoreProvider().create()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is of type java.lang.String");

        // Without a transactional participant, any store will do.
        new CommitParticipants(List.of(new RecordingCommitParticipant("a", calls, id -> Optional.empty())), Optional.empty())
                .checkOffsetStore(new KafkaFileOffsetProvider().create());
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void stopsTheCommitsOnlyWhenTheTransactionalParticipantAbortedItsTransaction() throws Exception {
        // A participant that fails before the transactional one is prepared leaves its transaction open for the next commit.
        final Exception failure = new IllegalStateException("Cannot prepare");
        final CommitParticipants failingFirst = new CommitParticipants(List.of(
                new RecordingCommitParticipant("a", calls, id -> {
                    throw failure;
                }),
                transactional("sink", id -> Optional.empty())), Optional.empty());
        assertThatThrownBy(() -> failingFirst.prepare(1)).isSameAs(failure);
        assertThat(failingFirst.transactionFailure()).isNull();

        // When the transactional participant fails to prepare, or is told the commit was aborted, its data may be gone.
        final CommitParticipants failingTransactional = new CommitParticipants(List.of(transactional("sink", id -> {
            throw failure;
        })), Optional.empty());
        calls.clear();
        assertThatThrownBy(() -> failingTransactional.prepare(1)).isSameAs(failure);
        assertThat(failingTransactional.transactionFailure()).isSameAs(failure);
        // It may have written part of its data in its transaction, so it is told to abort it.
        assertThat(calls).containsExactly("prepare sink 1", "aborted sink 1");

        final CommitParticipants aborted = new CommitParticipants(List.of(transactional("sink", id -> Optional.empty())), Optional.empty());
        aborted.prepare(1);
        aborted.aborted(1, failure);
        assertThat(aborted.transactionFailure()).isSameAs(failure);
    }

    private RecordingTransactionalCommitParticipant transactional(String name, RecordingCommitParticipant.Prepare prepare) {
        return new RecordingTransactionalCommitParticipant(name, calls, prepare, (id, transaction) -> transaction.commit());
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void countsTheStoredAndTheAbortedCommits() throws Exception {
        final CommitParticipants participants = new CommitParticipants(List.of(transactional("sink", id -> Optional.empty())), Optional.empty());
        final CommitMetricsMXBean metrics = participants.metrics();
        assertThat(metrics.getLastCommitId()).isZero();
        assertThat(metrics.getMilliSecondsSinceLastCommit()).isEqualTo(-1);
        assertThat(metrics.getLastCommitDurationInMilliseconds()).isEqualTo(-1);

        participants.prepare(1);
        participants.committed(committed(1));
        participants.prepare(2);
        participants.committed(committed(2));
        assertThat(metrics.getNumberOfCommits()).isEqualTo(2);
        assertThat(metrics.getLastCommitId()).isEqualTo(2);
        assertThat(metrics.getMilliSecondsSinceLastCommit()).isGreaterThanOrEqualTo(0);
        assertThat(metrics.getLastCommitDurationInMilliseconds()).isGreaterThanOrEqualTo(0);
        assertThat(metrics.isCommitsStopped()).isFalse();

        participants.prepare(3);
        participants.aborted(3, new IllegalStateException("Cannot commit"));
        assertThat(metrics.getNumberOfAbortedCommits()).isEqualTo(1);
        assertThat(metrics.getNumberOfCommits()).isEqualTo(2);
        assertThat(metrics.isCommitsStopped()).isTrue();
    }

    private static CommittedOffsets committed(long id) {
        return new CommittedOffsets() {
            @Override
            public long id() {
                return id;
            }

            @Override
            public Map<Map<String, ?>, Map<String, ?>> offsets() {
                return Map.of();
            }
        };
    }
}
