/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.engine.DebeziumEngine.CommitParticipant;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.engine.DebeziumEngine.ConnectorCallback;
import io.debezium.engine.DebeziumEngine.TransactionalCommitParticipant;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStore;

/**
 * The {@link CommitParticipant}s of the engine and the {@link ConnectorCallback} that each commit tells about its result.
 * <p>
 * It keeps the checkpoints that the commits store with the offsets: the ones that the participants returned for the commit in
 * progress, the last ones that a commit stored, and the ones read with the offset of each source partition at start. Every commit
 * writes the newest of these into the offset of each partition it stores, so that a commit for which a participant returns no
 * checkpoint, such as the one for records dropped by a transformation, does not remove the one stored before.
 * <p>
 * With a {@link TransactionalCommitParticipant}, the offset store writes the offsets in its transaction. Once a commit with it
 * failed after the participant wrote data in its transaction, the engine cannot tell whether that data and its offsets were stored,
 * so it makes no more commits.
 * <p>
 * Except for {@link #restoring(OffsetStorageReader)}, the methods are called while the engine holds the lock that serializes the
 * commits.
 */
final class CommitParticipants {

    private static final Logger LOGGER = LoggerFactory.getLogger(CommitParticipants.class);

    static final String CHECKPOINT_KEY_PREFIX = "__debezium.commit.";
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]+");

    private final List<CommitParticipant> participants;
    private final TransactionalCommitParticipant<?> transactional;
    private final Optional<ConnectorCallback> connectorCallback;
    // The failure of a commit with a transactional participant, after which the engine makes no more commits.
    private volatile Throwable transactionFailure;
    private final CommitMetrics metrics = new CommitMetrics(() -> transactionFailure != null);
    // The checkpoints returned for the commit in progress, by participant.
    private final Map<String, Map<String, ?>> preparing = new HashMap<>();
    // The checkpoints of the last commit that stored one, by participant.
    private final Map<String, Map<String, ?>> latest = new HashMap<>();
    // The checkpoints read at start with the offset of each partition, by participant.
    private final Map<Map<String, ?>, Map<String, Map<String, Object>>> restored = new ConcurrentHashMap<>();

    CommitParticipants(List<CommitParticipant> participants, Optional<ConnectorCallback> connectorCallback) {
        final Set<String> names = new LinkedHashSet<>();
        TransactionalCommitParticipant<?> transactional = null;
        for (CommitParticipant participant : participants) {
            if (participant instanceof TransactionalCommitParticipant<?> transactionalParticipant) {
                if (transactional != null) {
                    throw new IllegalArgumentException("An engine accepts only one transactional commit participant, but has "
                            + transactional.name() + " and " + participant.name());
                }
                transactional = transactionalParticipant;
            }
            final String name = participant.name();
            if (name == null || !NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("The name of a commit participant may contain only letters, digits, '_' and '-': " + name);
            }
            if (!names.add(name)) {
                throw new IllegalArgumentException("Two commit participants have the name " + name);
            }
        }
        this.participants = List.copyOf(participants);
        this.transactional = transactional;
        this.connectorCallback = connectorCallback;
        if (!names.isEmpty()) {
            LOGGER.info("The commits store the checkpoints of the commit participants {} with the offsets.", names);
        }
        if (transactional != null) {
            LOGGER.info("The commits write the offsets in the transaction of the commit participant '{}'.", transactional.name());
        }
    }

    /**
     * Checks that the offset store can join the transaction of the transactional participant, if there is one.
     *
     * @throws IllegalArgumentException if it cannot
     */
    void checkOffsetStore(OffsetStore offsetStore) {
        if (transactional == null) {
            return;
        }
        if (!(offsetStore instanceof TransactionalOffsetStore<?> transactionalStore)) {
            throw new IllegalArgumentException("The commit participant '" + transactional.name()
                    + "' is transactional, but the offset store " + offsetStore.getClass().getName() + " cannot write the offsets in a transaction.");
        }
        final Class<?> transactionType = transactional.transactionType();
        if (transactionType == null || !transactionalStore.transactionType().isAssignableFrom(transactionType)) {
            throw new IllegalArgumentException("The offset store " + offsetStore.getClass().getName() + " can write the offsets in a transaction of type "
                    + transactionalStore.transactionType().getName() + ", but the transaction of the commit participant '" + transactional.name()
                    + "' is of type " + (transactionType == null ? null : transactionType.getName()) + ".");
        }
    }

    /**
     * Registers the {@link CommitMetricsMXBean} of the engine, if it has participants.
     */
    void registerMetrics(String engineName) {
        if (!participants.isEmpty()) {
            metrics.register(engineName);
        }
    }

    void unregisterMetrics() {
        metrics.unregister();
    }

    CommitMetricsMXBean metrics() {
        return metrics;
    }

    /**
     * @return {@code true} if the offsets are written in the transaction of a participant
     */
    boolean isTransactional() {
        return transactional != null;
    }

    /**
     * @return the open transaction of the transactional participant, for the commit
     */
    Object transaction(long commitId) {
        final Object transaction = transactional.transaction(commitId);
        if (transaction == null) {
            throw new IllegalStateException("The commit participant '" + transactional.name() + "' returned no transaction.");
        }
        return transaction;
    }

    /**
     * Commits the transaction of the transactional participant, with the data and the offsets written in it.
     */
    void commit(long commitId) throws Exception {
        transactional.commit(commitId);
    }

    /**
     * @return the failure of a commit after which the engine makes no more commits, or {@code null}
     */
    Throwable transactionFailure() {
        return transactionFailure;
    }

    private void transactionFailed(Throwable cause) {
        if (transactionFailure == null) {
            transactionFailure = cause;
        }
    }

    /**
     * Prepares each participant for the commit. If one fails, aborts the ones already prepared and throws its failure. A
     * transactional participant that fails is aborted too, since it may have written part of its data in its transaction.
     */
    void prepare(long commitId) throws Exception {
        metrics.commitStarted();
        preparing.clear();
        final List<CommitParticipant> prepared = new ArrayList<>(participants.size());
        for (CommitParticipant participant : participants) {
            final Optional<Map<String, ?>> checkpoint;
            try {
                checkpoint = participant.prepare(commitId);
            }
            catch (Exception e) {
                if (participant == transactional) {
                    // The data the participant wrote in its transaction may be incomplete, so it aborts its transaction too.
                    prepared.add(participant);
                }
                abort(prepared, commitId, e);
                throw e;
            }
            prepared.add(participant);
            if (checkpoint != null && checkpoint.isPresent()) {
                preparing.put(participant.name(), Collections.unmodifiableMap(new LinkedHashMap<>(checkpoint.get())));
            }
        }
    }

    /**
     * @return the value to store for the offset of the partition: the offset with the checkpoint of each participant
     */
    Map<String, ?> checkpointed(Map<String, ?> partition, Map<String, ?> offset) {
        Map<String, Object> entry = null;
        for (CommitParticipant participant : participants) {
            final Map<String, ?> checkpoint = checkpoint(participant.name(), partition);
            if (checkpoint != null && !checkpoint.isEmpty()) {
                if (entry == null) {
                    entry = new LinkedHashMap<>(offset);
                }
                for (Map.Entry<String, ?> value : checkpoint.entrySet()) {
                    entry.put(CHECKPOINT_KEY_PREFIX + participant.name() + "." + value.getKey(), value.getValue());
                }
            }
        }
        return entry == null ? offset : entry;
    }

    /**
     * Tells the participants, then the connector callback, that the commit stored the offsets. Their failures are only logged.
     */
    void committed(CommittedOffsets committed) {
        metrics.commitStored(committed.id());
        latest.putAll(preparing);
        preparing.clear();
        for (CommitParticipant participant : participants) {
            try {
                participant.committed(committed);
            }
            catch (RuntimeException e) {
                LOGGER.warn("The offsets were stored, but the commit participant '{}' failed after the commit.", participant.name(), e);
            }
        }
        connectorCallback.ifPresent(callback -> {
            try {
                callback.offsetsCommitted(committed);
            }
            catch (RuntimeException e) {
                LOGGER.warn("The offsets were stored, but the connector callback failed after the commit.", e);
            }
        });
    }

    /**
     * Tells all the participants that the commit failed after they were prepared.
     */
    void aborted(long commitId, Throwable cause) {
        abort(participants, commitId, cause);
    }

    /**
     * Wraps the reader of the offset store, so that the connector reads the offsets without the checkpoints, and the participants
     * get the checkpoints.
     */
    OffsetStorageReader restoring(OffsetStorageReader reader) {
        return new OffsetStorageReader() {
            @Override
            public <T> Map<String, Object> offset(Map<String, T> partition) {
                return restore(partition, reader.offset(partition));
            }

            @Override
            public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                final Map<Map<String, T>, Map<String, Object>> offsets = new HashMap<>();
                reader.offsets(partitions).forEach((partition, offset) -> offsets.put(partition, restore(partition, offset)));
                return offsets;
            }
        };
    }

    private Map<String, ?> checkpoint(String name, Map<String, ?> partition) {
        if (preparing.containsKey(name)) {
            return preparing.get(name);
        }
        if (latest.containsKey(name)) {
            return latest.get(name);
        }
        final Map<String, Map<String, Object>> stored = restored.get(partition);
        return stored == null ? null : stored.get(name);
    }

    private void abort(List<CommitParticipant> prepared, long commitId, Throwable cause) {
        metrics.commitAborted();
        preparing.clear();
        if (transactional != null && prepared.contains(transactional)) {
            // The transactional participant aborts its transaction, with the data of the records marked as processed.
            transactionFailed(cause);
        }
        for (CommitParticipant participant : prepared) {
            try {
                participant.aborted(commitId, cause);
            }
            catch (RuntimeException e) {
                LOGGER.warn("The commit participant '{}' failed when told that the commit was aborted.", participant.name(), e);
            }
        }
    }

    /**
     * Removes the checkpoints from an offset read from the store, and passes them to the participants the first time the offset
     * of the partition is read.
     */
    private Map<String, Object> restore(Map<String, ?> partition, Map<String, Object> offset) {
        if (offset == null || offset.keySet().stream().noneMatch(key -> key.startsWith(CHECKPOINT_KEY_PREFIX))) {
            return offset;
        }
        final Map<String, Object> connectorOffset = new HashMap<>();
        final Map<String, Map<String, Object>> checkpoints = new HashMap<>();
        offset.forEach((key, value) -> {
            if (!key.startsWith(CHECKPOINT_KEY_PREFIX)) {
                connectorOffset.put(key, value);
                return;
            }
            final String nameAndKey = key.substring(CHECKPOINT_KEY_PREFIX.length());
            final int dot = nameAndKey.indexOf('.');
            if (dot > 0) {
                checkpoints.computeIfAbsent(nameAndKey.substring(0, dot), name -> new HashMap<>()).put(nameAndKey.substring(dot + 1), value);
            }
        });
        synchronized (restored) {
            if (restored.putIfAbsent(new HashMap<>(partition), checkpoints) == null) {
                for (CommitParticipant participant : participants) {
                    final Map<String, Object> checkpoint = checkpoints.get(participant.name());
                    if (checkpoint != null) {
                        participant.restored(partition, Collections.unmodifiableMap(checkpoint));
                    }
                }
            }
        }
        return connectorOffset;
    }
}
