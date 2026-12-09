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
import io.debezium.spi.storage.OffsetStorageReader;

/**
 * The {@link CommitParticipant}s of the engine and the {@link ConnectorCallback} that each commit tells about its result.
 * <p>
 * It keeps the checkpoints that the commits store with the offsets: the ones that the participants returned for the commit in
 * progress, the last ones that a commit stored, and the ones read with the offset of each source partition at start. Every commit
 * writes the newest of these into the offset of each partition it stores, so that a commit for which a participant returns no
 * checkpoint, such as the one for records dropped by a transformation, does not remove the one stored before.
 * <p>
 * Except for {@link #restoring(OffsetStorageReader)}, the methods are called while the engine holds the lock that serializes the
 * commits.
 */
final class CommitParticipants {

    private static final Logger LOGGER = LoggerFactory.getLogger(CommitParticipants.class);

    static final String CHECKPOINT_KEY_PREFIX = "__debezium.commit.";
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]+");

    private final List<CommitParticipant> participants;
    private final Optional<ConnectorCallback> connectorCallback;
    // The checkpoints returned for the commit in progress, by participant.
    private final Map<String, Map<String, ?>> preparing = new HashMap<>();
    // The checkpoints of the last commit that stored one, by participant.
    private final Map<String, Map<String, ?>> latest = new HashMap<>();
    // The checkpoints read at start with the offset of each partition, by participant.
    private final Map<Map<String, ?>, Map<String, Map<String, Object>>> restored = new ConcurrentHashMap<>();

    CommitParticipants(List<CommitParticipant> participants, Optional<ConnectorCallback> connectorCallback) {
        final Set<String> names = new LinkedHashSet<>();
        for (CommitParticipant participant : participants) {
            final String name = participant.name();
            if (name == null || !NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("The name of a commit participant may contain only letters, digits, '_' and '-': " + name);
            }
            if (!names.add(name)) {
                throw new IllegalArgumentException("Two commit participants have the name " + name);
            }
        }
        this.participants = List.copyOf(participants);
        this.connectorCallback = connectorCallback;
        if (!names.isEmpty()) {
            LOGGER.info("The commits store the checkpoints of the commit participants {} with the offsets.", names);
        }
    }

    /**
     * Prepares each participant for the commit. If one fails, aborts the ones already prepared and throws its failure.
     */
    void prepare(long commitId) throws Exception {
        preparing.clear();
        final List<CommitParticipant> prepared = new ArrayList<>(participants.size());
        for (CommitParticipant participant : participants) {
            final Optional<Map<String, ?>> checkpoint;
            try {
                checkpoint = participant.prepare(commitId);
            }
            catch (Exception e) {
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
        preparing.clear();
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
