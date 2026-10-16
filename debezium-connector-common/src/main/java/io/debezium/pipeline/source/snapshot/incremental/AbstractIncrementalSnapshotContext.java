/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.annotation.NotThreadSafe;
import io.debezium.pipeline.signal.actions.snapshotting.AdditionalCondition;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.HexConverter;
import io.debezium.util.Strings;

/**
 * A class describing current state of incremental snapshot
 *
 * @author Jiri Pechanec
 *
 */
@NotThreadSafe
public class AbstractIncrementalSnapshotContext<T> implements IncrementalSnapshotContext<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractIncrementalSnapshotContext.class);

    // TODO Consider which (if any) information should be exposed in source info
    public static final String INCREMENTAL_SNAPSHOT_KEY = "incremental_snapshot";

    public static final String EVENT_PRIMARY_KEY = INCREMENTAL_SNAPSHOT_KEY + "_primary_key";
    public static final String TABLE_MAXIMUM_KEY = INCREMENTAL_SNAPSHOT_KEY + "_maximum_key";
    public static final String TABLE_TOTAL_ROWS = INCREMENTAL_SNAPSHOT_KEY + "_total_rows";
    public static final String CORRELATION_ID = INCREMENTAL_SNAPSHOT_KEY + "_correlation_id";
    public static final String PER_TABLE_STATE_KEY = INCREMENTAL_SNAPSHOT_KEY + "_per_table_state";
    private static final String PER_TABLE_STATE_FIELD_ID = "id";
    private static final String PER_TABLE_STATE_FIELD_CHUNK_POS = "chunkPos";
    private static final String PER_TABLE_STATE_FIELD_MAX_KEY = "maxKey";
    private final SnapshotDataCollection<T> snapshotDataCollection = new SnapshotDataCollection<>(this);
    private final ObjectMapper perTableStateMapper = new ObjectMapper();
    private final TypeReference<List<LinkedHashMap<String, String>>> perTableStateTypeRef = new TypeReference<>() {
    };

    /**
     * {@code true} if window is opened and deduplication should be executed
     */
    protected boolean windowOpened = false;

    /**
     * The last primary key in chunk that is now in process.
     */
    private Object[] chunkEndPosition;

    // TODO After extracting add into source info optional block
    // incrementalSnapshotWindow{String from, String to}
    // State to be stored and recovered from offsets

    private final boolean useCatalogBeforeSchema;
    /**
     * The PK of the last record that was passed to Kafka Connect. In case of
     * connector restart the start of the first chunk will be populated from it.
     */
    private Object[] lastEventKeySent;

    private String currentChunkId;

    /**
     * The largest PK in the table at the start of snapshot.
     */
    private Object[] maximumKey;

    /**
     * The best-effort total number of rows the incremental snapshot will scan for the current table.
     * Empty when no count could be resolved. Persisted so per-table progress survives a connector restart.
     */
    private OptionalLong totalRows = OptionalLong.empty();

    private Table schema;

    private boolean schemaVerificationPassed;

    /**
     * The id of the signal that most recently added data collections to this context. When a further
     * signal arrives while a snapshot is running, this field is overwritten although collections queued
     * by earlier signals are still pending — so it only identifies the latest request (that is what the
     * notifications report). For per-chunk attribution the canonical value is the requesting signal's id
     * carried by each collection, {@link DataCollection#getCorrelationId()}, which is what the watermark
     * metadata uses.
     */
    private String correlationId;

    /**
     * Determines if the incremental snapshot was paused or not.
     */
    private final AtomicBoolean paused = new AtomicBoolean(false);
    private final LinkedBlockingQueue<String> dataCollectionsToStop = new LinkedBlockingQueue<>();

    /**
     * Supplies the resume state of the tables a parallel snapshot is reading, registered by the read strategy;
     * {@code null} while the snapshot reads sequentially.
     */
    private volatile Supplier<Map<T, PerTableStateSnapshot>> perTableStateSource;
    private Map<T, PerTableStateSnapshot> restoredPerTableState = Map.of();

    public AbstractIncrementalSnapshotContext(boolean useCatalogBeforeSchema) {
        this.useCatalogBeforeSchema = useCatalogBeforeSchema;
    }

    public boolean openWindow(String id) {
        if (notExpectedChunk(id)) {
            LOGGER.info("Received request to open window with id = '{}', expected = '{}', request ignored", id, currentChunkId);
            return false;
        }
        LOGGER.debug("Opening window for incremental snapshot chunk");
        windowOpened = true;
        return true;
    }

    public boolean closeWindow(String id) {
        if (notExpectedChunk(id)) {
            LOGGER.info("Received request to close window with id = '{}', expected = '{}', request ignored", id, currentChunkId);
            return false;
        }
        LOGGER.debug("Closing window for incremental snapshot chunk");
        windowOpened = false;
        return true;
    }

    public void pauseSnapshot() {
        LOGGER.info("Pausing incremental snapshot");
        paused.set(true);
    }

    public void resumeSnapshot() {
        LOGGER.info("Resuming incremental snapshot");
        paused.set(false);
    }

    public boolean isSnapshotPaused() {
        return paused.get();
    }

    public boolean shouldUseCatalogBeforeSchema() {
        return useCatalogBeforeSchema;
    }

    public TableId getPredicateBasedTableIdForId(TableId id) {
        return id;
    }

    public TableId getPredicateBasedTableIdForString(String id) {
        return TableId.parse(id, useCatalogBeforeSchema);
    }

    /**
     * The snapshotting process can receive out-of-order windowing signals after connector restart
     * as depending on committed offset position some signals can be replayed.
     * In extreme case a signal can be received even when the incremental snapshot was completed just
     * before the restart.
     * Such windowing signals are ignored.
     */
    private boolean notExpectedChunk(String id) {
        return currentChunkId == null || !id.startsWith(currentChunkId);
    }

    public boolean deduplicationNeeded() {
        return windowOpened;
    }

    private String arrayToSerializedString(Object[] array) {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(array);
            return HexConverter.convertToHexString(bos.toByteArray());
        }
        catch (IOException e) {
            throw new DebeziumException(String.format("Cannot serialize chunk information %s", array));
        }
    }

    private Object[] serializedStringToArray(String field, String serialized) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(HexConverter.convertFromHex(serialized));
                ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (Object[]) ois.readObject();
        }
        catch (Exception e) {
            throw new DebeziumException(String.format("Failed to deserialize '%s' with value '%s'", field, serialized),
                    e);
        }
    }

    @Override
    public List<String> getDataCollectionsToStop() {
        List<String> drainedList = new ArrayList<>();
        dataCollectionsToStop.drainTo(drainedList);
        return drainedList;
    }

    public boolean snapshotRunning() {
        return !snapshotDataCollection.isEmpty();
    }

    protected static <U> IncrementalSnapshotContext<U> init(AbstractIncrementalSnapshotContext<U> context, Map<String, ?> offsets) {
        final String lastEventSentKeyStr = (String) offsets.get(EVENT_PRIMARY_KEY);
        context.chunkEndPosition = (lastEventSentKeyStr != null)
                ? context.serializedStringToArray(EVENT_PRIMARY_KEY, lastEventSentKeyStr)
                : null;
        context.lastEventKeySent = context.chunkEndPosition;
        final String maximumKeyStr = (String) offsets.get(TABLE_MAXIMUM_KEY);
        context.maximumKey = (maximumKeyStr != null) ? context.serializedStringToArray(TABLE_MAXIMUM_KEY, maximumKeyStr)
                : null;
        final String totalRowsStr = (String) offsets.get(TABLE_TOTAL_ROWS);
        context.totalRows = (totalRowsStr != null) ? OptionalLong.of(Long.parseLong(totalRowsStr)) : OptionalLong.empty();
        final String dataCollectionsStr = (String) offsets.get(SnapshotDataCollection.DATA_COLLECTIONS_TO_SNAPSHOT_KEY);
        context.snapshotDataCollection.clear();
        if (dataCollectionsStr != null) {
            context.addTablesIdsToSnapshot(context.snapshotDataCollection.stringToDataCollections(dataCollectionsStr));
        }
        context.correlationId = (String) offsets.get(CORRELATION_ID);
        final String perTableStateStr = (String) offsets.get(PER_TABLE_STATE_KEY);
        context.restoredPerTableState = perTableStateStr != null
                ? context.jsonStringToPerTableState(perTableStateStr)
                : Map.of();
        return context;
    }

    public Map<String, Object> store(Map<String, Object> offset) {
        if (!snapshotRunning()) {
            return offset;
        }
        offset.put(EVENT_PRIMARY_KEY, arrayToSerializedString(lastEventKeySent));
        offset.put(TABLE_MAXIMUM_KEY, arrayToSerializedString(maximumKey));
        if (totalRows.isPresent()) {
            offset.put(TABLE_TOTAL_ROWS, String.valueOf(totalRows.getAsLong()));
        }
        else {
            // Clear any previous value so a total from an earlier collection cannot linger if the offset map is reused.
            offset.remove(TABLE_TOTAL_ROWS);
        }
        offset.put(SnapshotDataCollection.DATA_COLLECTIONS_TO_SNAPSHOT_KEY, snapshotDataCollection.dataCollectionsAsJsonString());
        offset.put(CORRELATION_ID, correlationId);
        final var source = perTableStateSource;
        if (source != null) {
            final Map<T, PerTableStateSnapshot> perTableState = source.get();
            if (!perTableState.isEmpty()) {
                offset.put(PER_TABLE_STATE_KEY, perTableStateAsJsonString(perTableState));
            }
        }
        return offset;
    }

    private void addTablesIdsToSnapshot(List<DataCollection<T>> dataCollectionIds) {
        snapshotDataCollection.add(dataCollectionIds);
    }

    @SuppressWarnings("unchecked")
    public List<DataCollection<T>> addDataCollectionNamesToSnapshot(String correlationId, List<String> dataCollectionIds, List<AdditionalCondition> additionalCondition,
                                                                    String surrogateKey) {

        LOGGER.trace("Adding data collections names {} to snapshot", dataCollectionIds);
        final List<DataCollection<T>> newDataCollectionIds = dataCollectionIds.stream()
                .map(buildDataCollection(additionalCondition, surrogateKey, correlationId))
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());
        addTablesIdsToSnapshot(newDataCollectionIds);
        this.correlationId = correlationId;
        return newDataCollectionIds;
    }

    private Function<String, Optional<DataCollection<T>>> buildDataCollection(List<AdditionalCondition> additionalCondition, String surrogateKey,
                                                                              String correlationId) {
        return expandedCollectionName -> {
            String filter = additionalCondition.stream()
                    .filter(condition -> condition.getDataCollection().matcher(expandedCollectionName).matches())
                    .map(AdditionalCondition::getFilter)
                    .findFirst()
                    .orElse("");
            try {
                TableId parsedTable = TableId.parse(expandedCollectionName, useCatalogBeforeSchema);
                return Optional.of(new DataCollection<T>((T) parsedTable, filter, surrogateKey, correlationId));
            }
            catch (Exception e) {
                LOGGER.warn("Unable to parse table identifier from {}. Skipping it.", expandedCollectionName);
                return Optional.empty();
            }
        };
    }

    @Override
    public void requestSnapshotStop(List<String> dataCollectionIds) {
        if (snapshotRunning()) {
            if (dataCollectionIds == null || dataCollectionIds.isEmpty()) {
                dataCollectionsToStop.add(".*");
            }
            else {
                dataCollectionsToStop.addAll(dataCollectionIds);
            }
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean removeDataCollectionFromSnapshot(String dataCollectionId) {
        final T collectionId = (T) TableId.parse(dataCollectionId, useCatalogBeforeSchema);
        return snapshotDataCollection.remove(List.of(new DataCollection<>(collectionId)));
    }

    @Override
    public List<DataCollection<T>> getDataCollections() {
        return new ArrayList<>(snapshotDataCollection.getDataCollectionsToSnapshot());
    }

    @Override
    public void unsetCorrelationId() {
        this.correlationId = null;
    }

    @Override
    public String getCorrelationId() {
        return this.correlationId;
    }

    public void sendEvent(Object[] key) {
        lastEventKeySent = key;
    }

    public DataCollection<T> currentDataCollectionId() {
        return snapshotDataCollection.peek();
    }

    public int dataCollectionsToBeSnapshottedCount() {
        return snapshotDataCollection.size();
    }

    public void nextChunkPosition(Object[] end) {
        chunkEndPosition = end;
    }

    public Object[] chunkEndPosititon() {
        return chunkEndPosition;
    }

    private void resetChunk() {
        lastEventKeySent = null;
        chunkEndPosition = null;
        maximumKey = null;
        schema = null;
        schemaVerificationPassed = false;
    }

    public void revertChunk() {
        chunkEndPosition = lastEventKeySent;
        windowOpened = false;
    }

    public boolean isNonInitialChunk() {
        return chunkEndPosition != null;
    }

    public DataCollection<T> nextDataCollection() {
        resetChunk();
        // The total row count is per data collection, so it is cleared only when advancing to the next one.
        totalRows = OptionalLong.empty();
        return snapshotDataCollection.getNext();
    }

    public void startNewChunk() {
        currentChunkId = UUID.randomUUID().toString();
        LOGGER.debug("Starting new chunk with id '{}'", currentChunkId);
    }

    public String currentChunkId() {
        return currentChunkId;
    }

    public void maximumKey(Object[] key) {
        maximumKey = key;
    }

    public Optional<Object[]> maximumKey() {
        return Optional.ofNullable(maximumKey);
    }

    @Override
    public void totalRows(OptionalLong totalRows) {
        this.totalRows = totalRows;
    }

    @Override
    public OptionalLong totalRows() {
        return totalRows;
    }

    @Override
    public Table getSchema() {
        return schema;
    }

    @Override
    public void setSchema(Table schema) {
        this.schema = schema;
    }

    @Override
    public boolean isSchemaVerificationPassed() {
        return schemaVerificationPassed;
    }

    @Override
    public void setSchemaVerificationPassed(boolean schemaVerificationPassed) {
        this.schemaVerificationPassed = schemaVerificationPassed;
        LOGGER.info("Incremental snapshot's schema verification passed = {}, schema = {}", schemaVerificationPassed, schema);
    }

    @Override
    public String toString() {
        return "IncrementalSnapshotContext [windowOpened=" + windowOpened + ", chunkEndPosition="
                + Arrays.toString(chunkEndPosition) + ", dataCollectionsToSnapshot=" + snapshotDataCollection.getDataCollectionsToSnapshot()
                + ", lastEventKeySent=" + Arrays.toString(lastEventKeySent) + ", maximumKey="
                + Arrays.toString(maximumKey) + "]";
    }

    public static final class PerTableStateSnapshot {
        private final Object[] chunkPosition;
        private final Object[] maximumKey;

        public PerTableStateSnapshot(Object[] chunkPosition, Object[] maximumKey) {
            this.chunkPosition = chunkPosition;
            this.maximumKey = maximumKey;
        }

        public Object[] chunkPosition() {
            return chunkPosition;
        }

        public Object[] maximumKey() {
            return maximumKey;
        }
    }

    /**
     * Registers the source of the per-table resume state that {@link #store} persists alongside the collection list.
     */
    public void perTableStateSource(Supplier<Map<T, PerTableStateSnapshot>> source) {
        this.perTableStateSource = source;
    }

    public Map<T, PerTableStateSnapshot> consumeRestoredPerTableState() {
        final var restored = restoredPerTableState;
        restoredPerTableState = Map.of();
        return restored;
    }

    private String perTableStateAsJsonString(Map<T, PerTableStateSnapshot> state) {
        try {
            final List<LinkedHashMap<String, String>> list = new ArrayList<>(state.size());
            for (Map.Entry<T, PerTableStateSnapshot> entry : state.entrySet()) {
                final LinkedHashMap<String, String> item = new LinkedHashMap<>();
                item.put(PER_TABLE_STATE_FIELD_ID, ((DataCollectionId) entry.getKey()).identifier());
                item.put(PER_TABLE_STATE_FIELD_CHUNK_POS,
                        entry.getValue().chunkPosition() != null
                                ? arrayToSerializedString(entry.getValue().chunkPosition())
                                : null);
                item.put(PER_TABLE_STATE_FIELD_MAX_KEY,
                        entry.getValue().maximumKey() != null
                                ? arrayToSerializedString(entry.getValue().maximumKey())
                                : null);
                list.add(item);
            }
            return perTableStateMapper.writeValueAsString(list);
        }
        catch (JsonProcessingException e) {
            throw new DebeziumException("Cannot serialize per-table state");
        }
    }

    @SuppressWarnings("unchecked")
    private Map<T, PerTableStateSnapshot> jsonStringToPerTableState(String json) {
        try {
            final List<LinkedHashMap<String, String>> list = perTableStateMapper.readValue(json, perTableStateTypeRef);
            final Map<T, PerTableStateSnapshot> result = new LinkedHashMap<>();
            for (LinkedHashMap<String, String> item : list) {
                final String id = item.get(PER_TABLE_STATE_FIELD_ID);
                final String chunkPos = item.get(PER_TABLE_STATE_FIELD_CHUNK_POS);
                final String maxKey = item.get(PER_TABLE_STATE_FIELD_MAX_KEY);
                final T key = (T) getPredicateBasedTableIdForString(id);
                final Object[] chunk = chunkPos != null
                        ? serializedStringToArray(PER_TABLE_STATE_FIELD_CHUNK_POS, chunkPos)
                        : null;
                final Object[] max = maxKey != null
                        ? serializedStringToArray(PER_TABLE_STATE_FIELD_MAX_KEY, maxKey)
                        : null;
                result.put(key, new PerTableStateSnapshot(chunk, max));
            }
            return result;
        }
        catch (JsonProcessingException e) {
            throw new DebeziumException("Cannot de-serialize per-table state: " + json);
        }
    }

    private static class SnapshotDataCollection<T> extends LinkedBlockingQueue<DataCollection<T>> {

        public static final String DATA_COLLECTIONS_TO_SNAPSHOT_KEY = INCREMENTAL_SNAPSHOT_KEY + "_collections";

        public static final String DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ID = DATA_COLLECTIONS_TO_SNAPSHOT_KEY + "_id";

        public static final String DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ADDITIONAL_CONDITION = DATA_COLLECTIONS_TO_SNAPSHOT_KEY
                + "_additional_condition";

        public static final String DATA_COLLECTIONS_TO_SNAPSHOT_KEY_SURROGATE_KEY = DATA_COLLECTIONS_TO_SNAPSHOT_KEY
                + "_surrogate_key";

        public static final String DATA_COLLECTIONS_TO_SNAPSHOT_KEY_CORRELATION_ID = DATA_COLLECTIONS_TO_SNAPSHOT_KEY
                + "_correlation_id";

        private final ObjectMapper mapper = new ObjectMapper();
        private final TypeReference<List<LinkedHashMap<String, String>>> mapperTypeRef = new TypeReference<>() {
        };
        private final Queue<DataCollection<T>> dataCollectionsToSnapshot = new LinkedList<>();
        private final AbstractIncrementalSnapshotContext<T> context;
        private String dataCollectionsToSnapshotJson;

        SnapshotDataCollection(AbstractIncrementalSnapshotContext<T> context) {
            this.context = context;
        }

        void add(List<DataCollection<T>> dataCollectionIds) {
            this.dataCollectionsToSnapshot.addAll(dataCollectionIds);
            this.dataCollectionsToSnapshotJson = computeJsonString();
        }

        DataCollection<T> getNext() {
            DataCollection<T> nextDataCollection = this.dataCollectionsToSnapshot.poll();
            this.dataCollectionsToSnapshotJson = computeJsonString();
            return nextDataCollection;
        }

        public DataCollection<T> peek() {
            return this.dataCollectionsToSnapshot.peek();
        }

        public int size() {
            return this.dataCollectionsToSnapshot.size();
        }

        public void clear() {
            this.dataCollectionsToSnapshot.clear();
            this.dataCollectionsToSnapshotJson = null;
        }

        public boolean isEmpty() {
            return this.dataCollectionsToSnapshot.isEmpty();
        }

        public boolean remove(List<DataCollection<T>> toRemove) {
            boolean removed = this.dataCollectionsToSnapshot.removeAll(toRemove);
            this.dataCollectionsToSnapshotJson = computeJsonString();
            return removed;
        }

        public String dataCollectionsAsJsonString() {

            if (!Strings.isNullOrEmpty(dataCollectionsToSnapshotJson)) {
                // A cached value to improve performance since this method is called in the "store"
                // that is called during events processing
                return dataCollectionsToSnapshotJson;
            }

            return computeJsonString();
        }

        public Queue<DataCollection<T>> getDataCollectionsToSnapshot() {
            return this.dataCollectionsToSnapshot;
        }

        private String computeJsonString() {
            // TODO Handle non-standard table ids containing dots, commas etc.

            try {
                List<LinkedHashMap<String, String>> dataCollectionsMap = dataCollectionsToSnapshot.stream()
                        .map(x -> {
                            LinkedHashMap<String, String> map = new LinkedHashMap<>();
                            map.put(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ID, context.getPredicateBasedTableIdForId((TableId) x.getId()).toString());
                            map.put(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ADDITIONAL_CONDITION, x.getAdditionalCondition().orElse(null));
                            map.put(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_SURROGATE_KEY, x.getSurrogateKey().orElse(null));
                            map.put(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_CORRELATION_ID, x.getCorrelationId().orElse(null));
                            return map;
                        })
                        .collect(Collectors.toList());

                return mapper.writeValueAsString(dataCollectionsMap);
            }
            catch (JsonProcessingException e) {
                throw new DebeziumException("Cannot serialize dataCollectionsToSnapshot information");
            }
        }

        private List<DataCollection<T>> stringToDataCollections(String dataCollectionsStr) {
            try {
                List<LinkedHashMap<String, String>> dataCollections = mapper.readValue(dataCollectionsStr, mapperTypeRef);
                return dataCollections.stream()
                        .map(x -> new DataCollection<>((T) context.getPredicateBasedTableIdForString(x.get(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ID)),
                                Optional.ofNullable(x.get(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_ADDITIONAL_CONDITION)).orElse(""),
                                Optional.ofNullable(x.get(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_SURROGATE_KEY)).orElse(""),
                                x.get(DATA_COLLECTIONS_TO_SNAPSHOT_KEY_CORRELATION_ID)))
                        .collect(Collectors.toList());
            }
            catch (JsonProcessingException e) {
                throw new DebeziumException("Cannot de-serialize dataCollectionsToSnapshot information: " + dataCollectionsStr);
            }
        }
    }
}
