/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static java.util.stream.Collectors.toMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.mongodb.MongoDbConnectorConfig.SnapshotMode;
import io.debezium.connector.mongodb.snapshot.MongoDbIncrementalSnapshotChangeEventSource;
import io.debezium.data.Envelope;
import io.debezium.data.VerifyRecord;
import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.StopEngineException;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.notification.IncrementalSnapshotNotificationService;
import io.debezium.pipeline.notification.channels.SinkNotificationChannel;
import io.debezium.pipeline.signal.actions.snapshotting.StopSnapshot;
import io.debezium.util.Testing;

/**
 * Test to verify incremental snapshotting for MongoDB.
 *
 * @author Jiri Pechanec
 */
public class IncrementalSnapshotIT extends AbstractMongoConnectorIT {

    protected static final int ROW_COUNT = 1_000;
    private static final int MAXIMUM_NO_RECORDS_CONSUMES = 3;

    private static final String DATABASE_NAME = "dbA";
    private static final String COLLECTION_NAME = "c1";
    private static final String COLLECTION2_NAME = "c2";
    private static final String SIGNAL_COLLECTION_NAME = DATABASE_NAME + ".signals";
    private static final String FULL_COLLECTION_NAME = DATABASE_NAME + "." + COLLECTION_NAME;
    private static final String FULL_COLLECTION2_NAME = DATABASE_NAME + "." + COLLECTION2_NAME;

    private static final String DOCUMENT_ID = "_id";

    @BeforeEach
    void before() {
        // Set up the replication context for connections ...
        context = new MongoDbTaskContext(config().build());

        TestHelper.cleanDatabase(mongo, DATABASE_NAME);
    }

    @AfterEach
    void after() {
        TestHelper.cleanDatabase(mongo, DATABASE_NAME);
    }

    protected Class<MongoDbConnector> connectorClass() {
        return MongoDbConnector.class;
    }

    protected Configuration.Builder config() {
        return TestHelper.getConfiguration(mongo)
                .edit()
                .with(MongoDbConnectorConfig.DATABASE_INCLUDE_LIST, DATABASE_NAME)
                .with(MongoDbConnectorConfig.COLLECTION_INCLUDE_LIST, fullDataCollectionName() + ",dbA.c1,dbA.c2")
                .with(MongoDbConnectorConfig.SIGNAL_DATA_COLLECTION, SIGNAL_COLLECTION_NAME)
                .with(MongoDbConnectorConfig.SIGNAL_POLL_INTERVAL_MS, 5)
                .with(MongoDbConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 10)
                .with(MongoDbConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA);
    }

    protected String dataCollectionName() {
        return COLLECTION_NAME;
    }

    protected List<String> dataCollectionNames() {
        return List.of(COLLECTION_NAME, COLLECTION2_NAME);
    }

    protected String fullDataCollectionName() {
        return FULL_COLLECTION_NAME;
    }

    protected List<String> fullDataCollectionNames() {
        return List.of(FULL_COLLECTION_NAME, FULL_COLLECTION2_NAME);
    }

    protected String topicName() {
        return "mongo1" + "." + fullDataCollectionName();
    }

    protected List<String> topicNames() {
        return fullDataCollectionNames().stream().map(x -> "mongo1." + x).collect(Collectors.toList());
    }

    protected void populateDataCollection(String dataCollectionName) {
        final Document[] documents = new Document[ROW_COUNT];
        for (int i = 0; i < ROW_COUNT; i++) {
            final Document doc = new Document();
            doc.append(DOCUMENT_ID, i + 1).append("aa", i);
            documents[i] = doc;
        }
        insertDocumentsInTx(DATABASE_NAME, dataCollectionName, documents);
    }

    protected void populateDataCollection() {
        populateDataCollection(dataCollectionName());
    }

    protected void populateDataCollections() {
        for (String dataCollectionName : dataCollectionNames()) {
            populateDataCollection(dataCollectionName);
        }
    }

    protected void insertAdditionalData() {
        insertAdditionalData(COLLECTION_NAME);
    }

    protected void insertAdditionalData(String collectionName) {
        final Document[] documents = new Document[ROW_COUNT];
        for (int i = 0; i < ROW_COUNT; i++) {
            final Document doc = new Document();
            doc.append(DOCUMENT_ID, i + ROW_COUNT + 1).append("aa", i + ROW_COUNT);
            documents[i] = doc;
        }
        insertDocumentsInTx(DATABASE_NAME, collectionName, documents);
    }

    protected void updateData(int batchSize) {

        for (int i = 0; i < ROW_COUNT / batchSize; i++) {
            final Document gt = new Document();
            gt.append("$gt", i * batchSize);

            final Document lte = new Document();
            lte.append("$lte", (i + 1) * batchSize);

            final Document filter = new Document();
            filter.append("$and", Arrays.asList(
                    (new Document()).append(DOCUMENT_ID, gt),
                    (new Document()).append(DOCUMENT_ID, lte)));

            final Document update = new Document();
            update.append("$inc", (new Document()).append("aa", 2000));

            updateDocumentsInTx(DATABASE_NAME, COLLECTION_NAME, filter, update);
        }
    }

    protected void startConnector(Function<Configuration.Builder, Configuration.Builder> custConfig) {
        startConnector(custConfig, loggingCompletion());
    }

    protected void startConnector(Function<Configuration.Builder, Configuration.Builder> custConfig, DebeziumEngine.CompletionCallback callback) {
        final Configuration config = custConfig.apply(config()).build();
        start(connectorClass(), config, callback);
        waitForConnectorToStart();

        waitForAvailableRecords(5, TimeUnit.SECONDS);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();
    }

    protected void startConnector() {
        startConnector(Function.identity(), loggingCompletion());
    }

    protected void waitForConnectorToStart() {
        assertConnectorIsRunning();
    }

    protected void sendAdHocSnapshotSignal(String... dataCollectionIds) throws SQLException {
        final String dataCollectionIdsList = Arrays.stream(dataCollectionIds)
                .map(x -> "\\\"" + x + "\\\"")
                .collect(Collectors.joining(", "));
        insertDocuments("dbA", "signals",
                new Document[]{ Document.parse("{\"type\": \"execute-snapshot\", \"payload\": \"{\\\"data-collections\\\": [" + dataCollectionIdsList + "]}\"}") });
    }

    protected void sendAdHocSnapshotStopSignal(String... dataCollectionIds) throws SQLException {
        final String dataCollections;
        if (dataCollectionIds.length == 0) {
            dataCollections = "";
        }
        else {
            final String dataCollectionIdsList = Arrays.stream(dataCollectionIds)
                    .map(x -> "\\\"" + x + "\\\"")
                    .collect(Collectors.joining(", "));
            dataCollections = ", \\\"data-collections\\\": [" + dataCollectionIdsList + "]";
        }
        insertDocuments("dbA", "signals",
                new Document[]{ Document.parse(
                        "{\"type\": \"stop-snapshot\", \"payload\": \"{"
                                + "\\\"type\\\": \\\"INCREMENTAL\\\""
                                + dataCollections
                                + "}\"}") });
    }

    protected void sendAdHocSnapshotSignalWithAdditionalConditions(Map<String, String> additionalConditions, String... dataCollectionIds) throws SQLException {
        final String conditions = additionalConditions.entrySet().stream()
                .map(e -> String.format("{\"data-collection\": \"%s\", \"filter\": \"%s\"}", e.getKey(), e.getValue())).collect(
                        Collectors.joining(","));
        final String dataCollectionIdsList = Arrays.stream(dataCollectionIds)
                .map(x -> "\"" + x + "\"")
                .collect(Collectors.joining(", "));
        insertDocuments("dbA", "signals",
                Document.parse("{\"type\": \"execute-snapshot\", \"payload\": {"
                        + "\"type\": \"INCREMENTAL\","
                        + "\"data-collections\": [" + dataCollectionIdsList + "],"
                        + "\"additional-conditions\": [" + conditions + "]}}"));
    }

    protected void sendAdHocSnapshotSignal() throws SQLException {
        sendAdHocSnapshotSignal(fullDataCollectionName());
    }

    protected void sendPauseSignal() throws SQLException {
        insertDocuments("dbA", "signals",
                new Document[]{ Document.parse("{\"type\": \"pause-snapshot\", \"payload\": \"{}\"}") });
    }

    protected void sendResumeSignal() throws SQLException {
        insertDocuments("dbA", "signals",
                new Document[]{ Document.parse("{\"type\": \"resume-snapshot\", \"payload\": \"{}\"}") });
    }

    protected void sendAdHocSnapshotSignalWithId(String signalId, String... dataCollectionIds) {
        insertDocuments(DATABASE_NAME, "signals",
                new Document("_id", signalId)
                        .append("type", "execute-snapshot")
                        .append("payload", new Document("data-collections", List.of(dataCollectionIds)).toJson()));
    }

    protected void sendAdHocSnapshotStopSignalWithId(String signalId, String... dataCollectionIds) {
        insertDocuments(DATABASE_NAME, "signals",
                new Document("_id", signalId)
                        .append("type", "stop-snapshot")
                        .append("payload", new Document("type", "INCREMENTAL")
                                .append("data-collections", List.of(dataCollectionIds))
                                .toJson()));
    }

    protected Map<Integer, Integer> consumeMixedWithIncrementalSnapshot(int recordCount) throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, topicName());
    }

    protected Map<Integer, Integer> consumeMixedWithIncrementalSnapshot(int recordCount, String topicName) throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, this::extractFieldValue, x -> true, null, topicName);
    }

    protected Integer extractFieldValue(SourceRecord record) {
        final String after = ((Struct) record.value()).getString("after");
        final Pattern p = Pattern.compile("\"" + valueFieldName() + "\": (\\d+)");
        final Matcher m = p.matcher(after);
        m.find();
        return Integer.parseInt(m.group(1));
    }

    protected <V> Map<Integer, V> consumeMixedWithIncrementalSnapshot(int recordCount, Function<SourceRecord, V> valueConverter,
                                                                      Predicate<Map.Entry<Integer, V>> dataCompleted,
                                                                      Consumer<List<SourceRecord>> recordConsumer,
                                                                      String topicName)
            throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, dataCompleted,
                k -> Integer.parseInt(k.getString(pkFieldName())), valueConverter, topicName, recordConsumer);
    }

    protected <V, K> Map<K, V> consumeMixedWithIncrementalSnapshot(int recordCount,
                                                                   Predicate<Map.Entry<K, V>> dataCompleted,
                                                                   Function<Struct, K> idCalculator,
                                                                   Function<SourceRecord, V> valueConverter,
                                                                   String topicName,
                                                                   Consumer<List<SourceRecord>> recordConsumer)
            throws InterruptedException {
        final Map<K, V> dbChanges = new HashMap<>();
        int noRecords = 0;
        for (;;) {
            final SourceRecords records = consumeRecordsByTopic(1);
            final List<SourceRecord> dataRecords = records.recordsForTopic(topicName);
            if (records.allRecordsInOrder().isEmpty()) {
                noRecords++;
                assertThat(noRecords).describedAs(String.format("Too many no data record results, %d < %d", dbChanges.size(), recordCount))
                        .isLessThanOrEqualTo(MAXIMUM_NO_RECORDS_CONSUMES);
                continue;
            }
            noRecords = 0;
            if (dataRecords == null || dataRecords.isEmpty()) {
                continue;
            }
            dataRecords.forEach(record -> {
                Testing.print(record);
                final var envelope = (Struct) record.value();
                final var token = envelope.getStruct(Envelope.FieldName.SOURCE).getString(SourceInfo.RESUME_TOKEN);
                if (Envelope.Operation.READ.code().equals(envelope.getString(Envelope.FieldName.OPERATION))) {
                    assertThat(token).isNull();
                }
                else {
                    assertThat(BsonDocument.parse(token))
                            .isEqualTo(ResumeTokens.fromBase64((String) record.sourceOffset().get(SourceInfo.RESUME_TOKEN)));
                }
                final K id = idCalculator.apply((Struct) record.key());
                final V value = valueConverter.apply(record);
                dbChanges.put(id, value);
            });
            if (recordConsumer != null) {
                recordConsumer.accept(dataRecords);
            }
            if (dbChanges.size() >= recordCount) {
                if (!dbChanges.entrySet().stream().anyMatch(dataCompleted.negate())) {
                    break;
                }
            }
        }

        assertThat(dbChanges).hasSize(recordCount);
        return dbChanges;
    }

    protected Map<Integer, SourceRecord> consumeRecordsMixedWithIncrementalSnapshot(int recordCount) throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, Function.identity(), x -> true, null, topicName());
    }

    protected Map<Integer, Integer> consumeMixedWithIncrementalSnapshot(int recordCount, Predicate<Map.Entry<Integer, Integer>> dataCompleted,
                                                                        Consumer<List<SourceRecord>> recordConsumer)
            throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, this::extractFieldValue, dataCompleted, recordConsumer, topicName());
    }

    protected Map<Integer, SourceRecord> consumeRecordsMixedWithIncrementalSnapshot(int recordCount, Predicate<Map.Entry<Integer, SourceRecord>> dataCompleted,
                                                                                    Consumer<List<SourceRecord>> recordConsumer)
            throws InterruptedException {
        return consumeMixedWithIncrementalSnapshot(recordCount, Function.identity(), dataCompleted, recordConsumer, topicName());
    }

    protected String valueFieldName() {
        return "aa";
    }

    protected String pkFieldName() {
        return "id";
    }

    private <K> void snapshotOnly(K initialId, Function<K, K> idGenerator) throws Exception {
        final Map<K, Document> documents = new LinkedHashMap<>();

        K key = initialId;
        for (int i = 0; i < ROW_COUNT; i++) {
            final Document doc = new Document();
            doc.append(DOCUMENT_ID, key).append(valueFieldName(), i);
            documents.put(key, doc);
            key = idGenerator.apply(key);
        }
        insertDocumentsInTx(DATABASE_NAME, COLLECTION_NAME, documents.values().toArray(Document[]::new));

        startConnector();
        sendAdHocSnapshotSignal();

        final var dbChanges = consumeMixedWithIncrementalSnapshot(
                ROW_COUNT,
                x -> true,
                k -> k.getString(pkFieldName()),
                this::extractFieldValue,
                topicName(), null);

        var serialization = new JsonSerialization(MongoDbConnectorConfig.JsonSerializationMode.LEGACY);

        try (var connection = connect()) {
            var codecs = connection.getDatabase(DATABASE_NAME)
                    .getCollection(COLLECTION_NAME)
                    .getCodecRegistry();

            var expected = documents.values()
                    .stream()
                    .map(d -> d.toBsonDocument(BsonDocument.class, codecs))
                    .collect(toMap(
                            serialization::getDocumentId,
                            d -> d.getInt32(valueFieldName()).getValue()));

            assertThat(dbChanges).containsAllEntriesOf(expected);
        }
    }

    @Test
    public void chunkReadErrorFailsConnectorWhenFailOnErrorEnabled() throws Exception {
        // Testing.Print.enable();

        final Document[] documents = new Document[10];
        for (int i = 0; i < documents.length; i++) {
            documents[i] = new Document().append(DOCUMENT_ID, i + 1).append(valueFieldName(), i);
        }
        insertDocumentsInTx(DATABASE_NAME, COLLECTION_NAME, documents);

        final CountDownLatch engineStoppedWithError = new CountDownLatch(1);
        // retries are disabled so that the (retriable) read error fails the engine immediately
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_FAIL_ON_ERROR, true)
                .with(CommonConnectorConfig.MAX_RETRIES_ON_ERROR, 0),
                (success, message, error) -> {
                    if (error != null) {
                        engineStoppedWithError.countDown();
                    }
                });

        // invalid query operator: the chunk read fails on the server
        sendAdHocSnapshotSignalWithAdditionalConditions(Map.of(fullDataCollectionName(), "{\\\"$nosuchop\\\": 1}"), fullDataCollectionName());

        assertThat(engineStoppedWithError.await(waitTimeForRecords() * 5L, TimeUnit.SECONDS))
                .describedAs("Connector should fail when an incremental snapshot chunk cannot be read")
                .isTrue();
        assertConnectorNotRunning();
    }

    @Test
    public void unknownCollectionFailsConnectorWhenFailOnErrorEnabled() throws Exception {
        final CountDownLatch engineStoppedWithError = new CountDownLatch(1);
        // retries are disabled so that the failure fails the engine immediately
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_FAIL_ON_ERROR, true)
                .with(CommonConnectorConfig.MAX_RETRIES_ON_ERROR, 0),
                (success, message, error) -> {
                    if (error != null) {
                        engineStoppedWithError.countDown();
                    }
                });

        // the signalled collection does not exist: the empty read only reports "finished as it is empty"
        // when the collection actually exists, so this snapshot must fail instead
        sendAdHocSnapshotSignal(DATABASE_NAME + ".nonexistent");

        assertThat(engineStoppedWithError.await(waitTimeForRecords() * 5L, TimeUnit.SECONDS))
                .describedAs("Connector should fail when a signalled collection does not exist")
                .isTrue();
        assertConnectorNotRunning();
    }

    @Test
    void shouldStreamWithDatabaseIncludeList() throws InterruptedException {
        startConnector(
                config -> config
                        .with(MongoDbConnectorConfig.DATABASE_INCLUDE_LIST, DATABASE_NAME)
                        .without(MongoDbConnectorConfig.COLLECTION_INCLUDE_LIST.name()),
                loggingCompletion());
        assertConnectorIsRunning();
        assertNoRecordsToConsume();
        insertDocuments(DATABASE_NAME, COLLECTION_NAME, new Document("foo", "bar"));
        SourceRecords records = consumeRecordsByTopic(1);
        records.topics().forEach(System.out::println);

        assertThat(records.topics()).contains(topicName());
        assertThat(records.recordsForTopic(topicName())).hasSize(1);
    }

    @Test
    @FixFor("debezium/dbz#2677")
    void shouldReleaseSnapshotThreadsOnceTheSnapshotCompletes() throws Exception {
        assertThat(incrementalSnapshotThreadNames()).isEmpty();

        final Map<Integer, Document> documents = new LinkedHashMap<>();
        for (int i = 0; i < ROW_COUNT; i++) {
            documents.put(i, new Document().append(DOCUMENT_ID, i).append(valueFieldName(), i));
        }
        insertDocumentsInTx(DATABASE_NAME, COLLECTION_NAME, documents.values().toArray(Document[]::new));

        startConnector();
        sendAdHocSnapshotSignal();

        consumeMixedWithIncrementalSnapshot(
                ROW_COUNT,
                x -> true,
                k -> k.getString(pkFieldName()),
                this::extractFieldValue,
                topicName(), null);

        Awaitility.await("incremental snapshot threads to be released")
                .atMost(waitTimeForRecords() * 10L, TimeUnit.SECONDS)
                .until(() -> incrementalSnapshotThreadNames().isEmpty());
    }

    private static List<String> incrementalSnapshotThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.contains("incremental-snapshot"))
                .collect(Collectors.toList());
    }

    @Test
    void snapshotOnlyInt32() throws Exception {
        snapshotOnly(0, k -> k + 1);
    }

    @Test
    void snapshotOnlyWithInt64() throws Exception {
        long firstKey = Integer.MAX_VALUE + 1L;
        snapshotOnly(firstKey, k -> k + 1);
    }

    @Test
    void snapshotOnlyDouble() throws Exception {
        snapshotOnly(0.0, k -> k + 1);
    }

    @Test
    void snapshotOnlyDecimal128() throws Exception {
        Assumptions.assumeTrue(TestHelper.decimal128Supported(), "Decimal 128 not supported");
        BigDecimal firstKey = BigDecimal.valueOf(Long.MAX_VALUE).add(BigDecimal.ONE);
        snapshotOnly(firstKey, k -> k.add(BigDecimal.ONE));
    }

    @Test
    void snapshotOnlyObjectId() throws Exception {
        ObjectId firstKey = new ObjectId();
        snapshotOnly(firstKey, k -> new ObjectId());
    }

    @Test
    void snapshotOnlyUUID() throws Exception {
        snapshotOnly(UUID.randomUUID(), k -> UUID.randomUUID());
    }

    @Test
    @FixFor("debezium/dbz#765")
    void snapshotOnlyDate() throws Exception {
        Date firstKey = new Date();
        snapshotOnly(firstKey, k -> new Date(k.getTime() + 1000));
    }

    @Test
    void snapshotOnlyString() throws Exception {
        Supplier<String> keySupplier = () -> java.util.UUID.randomUUID().toString();
        snapshotOnly(keySupplier.get(), k -> keySupplier.get());
    }

    @Test
    void invalidTablesInTheList() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector();

        sendAdHocSnapshotSignal("dbA.invalid1", fullDataCollectionName(), "invalid2");

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("debezium/dbz#2717")
    void shouldResumeUnfinishedWindowAfterRestart() throws Exception {
        populateDataCollection();
        final Configuration config = config().build();
        final var recordCounter = new AtomicInteger();
        start(connectorClass(), config, loggingCompletion(), null, record -> {
            // Stop delivery inside a window, even if the source has already queued later windows.
            if (record.topic().equals(topicName()) && recordCounter.incrementAndGet() == 51) {
                throw new StopEngineException("Restart inside an incremental snapshot window");
            }
        }, false);
        waitForConnectorToStart();
        waitForAvailableRecords(1, TimeUnit.SECONDS);
        assertNoRecordsToConsume();
        sendAdHocSnapshotSignal();

        Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> !isEngineRunning.get());
        stopConnector();
        assertThat(recordCounter).hasValue(51);
        assertConnectorNotRunning();

        start(connectorClass(), config);
        waitForConnectorToStart();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    void snapshotOnlyWithRestart() throws Exception {
        // Testing.Print.enable();

        LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);

        populateDataCollection();
        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForConnectorToStart();

        waitForAvailableRecords(1, TimeUnit.SECONDS);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();

        sendAdHocSnapshotSignal();

        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .until(() -> interceptor
                        .containsMessage("No data returned by the query, incremental snapshotting of table '" + fullDataCollectionName() + "' finished"));

        final int expectedRecordCount = ROW_COUNT;
        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, x -> true,
                x -> {
                    if (recordCounter.addAndGet(x.size()) > 50 && !restarted.get()) {
                        stopConnector();
                        assertConnectorNotRunning();

                        start(connectorClass(), config);
                        waitForConnectorToStart();
                        restarted.set(true);
                    }
                });
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    void inserts() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector();

        sendAdHocSnapshotSignal();

        insertAdditionalData();

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    void updates() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector();

        sendAdHocSnapshotSignal();

        updateData(10);

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    void updatesWithRestart() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        final Configuration config = config().build();
        startAndConsumeTillEnd(connectorClass(), config);
        waitForConnectorToStart();

        waitForAvailableRecords(1, TimeUnit.SECONDS);
        // there shouldn't be any snapshot records
        assertNoRecordsToConsume();

        sendAdHocSnapshotSignal();

        updateData(10);

        final int expectedRecordCount = ROW_COUNT;
        final AtomicInteger recordCounter = new AtomicInteger();
        final AtomicBoolean restarted = new AtomicBoolean();
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, x -> {
                    if (recordCounter.addAndGet(x.size()) > 50 && !restarted.get()) {
                        stopConnector();
                        assertConnectorNotRunning();

                        start(connectorClass(), config);
                        waitForConnectorToStart();
                        restarted.set(true);
                    }
                });
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    void updatesLargeChunk() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, ROW_COUNT));

        sendAdHocSnapshotSignal();

        updateData(ROW_COUNT);

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount,
                x -> x.getValue() >= 2000, null);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i + 2000));
        }
    }

    @Test
    @FixFor("DBZ-4271")
    public void stopCurrentIncrementalSnapshotWithoutCollectionsAndTakeNewNewIncrementalSnapshotAfterRestart() throws Exception {
        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateDataCollection();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1));

        // Send ad-hoc start incremental snapshot signal and wait for incremental snapshots to start
        sendAdHocSnapshotSignalAndWait();

        // stop ad-hoc snapshot without specifying any collections, canceling the entire incremental snapshot
        // This waits until we've received the stop signal.
        sendAdHocSnapshotStopSignalAndWait();

        // Consume any residual left-over events after stopping incremental snapshots such as open/close
        // and wait for the stop message in the connector logs
        assertThat(consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(
                interceptor, "Removed collections from incremental snapshot: ")).isTrue();

        // stop the connector
        stopConnector((r) -> interceptor.clear());

        // restart the connector
        // should start with no available records, should not have any incremental snapshot state
        startConnector();
        assertThat(interceptor.containsMessage("No incremental snapshot in progress")).isTrue();

        sendAdHocSnapshotSignal();

        insertAdditionalData();

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-4271")
    public void stopCurrentIncrementalSnapshotWithAllCollectionsAndTakeNewNewIncrementalSnapshotAfterRestart() throws Exception {
        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateDataCollection();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1));

        // Send ad-hoc start incremental snapshot signal and wait for incremental snapshots to start
        sendAdHocSnapshotSignalAndWait();

        // stop ad-hoc snapshot without specifying any collections, canceling the entire incremental snapshot
        // This waits until we've received the stop signal.
        sendAdHocSnapshotStopSignalAndWait(fullDataCollectionName());

        // Consume any residual left-over events after stopping incremental snapshots such as open/close
        // and wait for the stop message in the connector logs
        assertThat(consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(
                interceptor, "Removing '[" + fullDataCollectionName() + "]' collections from incremental snapshot")).isTrue();

        // stop the connector
        stopConnector((r) -> interceptor.clear());

        // restart the connector
        // should start with no available records, should not have any incremental snapshot state
        startConnector();
        assertThat(interceptor.containsMessage("No incremental snapshot in progress")).isTrue();

        sendAdHocSnapshotSignal();

        insertAdditionalData();

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-4271")
    public void removeNotYetCapturedCollectionFromInProgressIncrementalSnapshot() throws Exception {
        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 250, this gives us enough granularity with the incremental
        // snapshot to have a couple round trips for the first table but enough table to trigger
        // the removal of the second table before it starts being processed.
        populateDataCollections();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 250));

        final List<String> collectionIds = fullDataCollectionNames();
        assertThat(collectionIds).hasSize(2);

        final String collectionIdToRemove = collectionIds.get(1);

        // Send the start signal for all collections and stop for the second collection
        sendAdHocSnapshotSignal(collectionIds.toArray(new String[0]));
        sendAdHocSnapshotStopSignal(collectionIdToRemove);

        // Wait until the stop has been processed, verifying it was removed from the snapshot.
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .until(() -> interceptor.containsMessage("Removing '[" + collectionIdToRemove + "]' collections from incremental snapshot"));

        insertAdditionalData(COLLECTION_NAME);

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, topicName());
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("DBZ-4271")
    public void removeStartedCapturedCollectionFromInProgressIncrementalSnapshot() throws Exception {
        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);

        // We will use chunk size of 250, this gives us enough granularity with the incremental
        // snapshot to have a couple round trips for the first table but enough table to trigger
        // the removal of the second table before it starts being processed.
        populateDataCollections();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 250));

        final List<String> collectionIds = fullDataCollectionNames();
        assertThat(collectionIds).hasSize(2);

        final List<String> topicNames = topicNames();
        assertThat(topicNames).hasSize(2);

        final String collectionIdToRemove = collectionIds.get(0);

        // Send the start signal for all collections and stop for the second collection
        sendAdHocSnapshotSignal(collectionIds.toArray(new String[0]));
        sendAdHocSnapshotStopSignal(collectionIdToRemove);

        // Wait until the stop has been processed, verifying it was removed from the snapshot.
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .until(() -> interceptor.containsMessage("Removing '[" + collectionIdToRemove + "]' collections from incremental snapshot"));

        insertAdditionalData(COLLECTION2_NAME);

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, topicNames.get(1));
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("debezium/dbz#2641")
    void pauseDuringSnapshot() throws Exception {
        populateDataCollection();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1));
        waitForConnectorToStart();

        sendAdHocSnapshotSignal();

        final Map<Integer, Integer> dbChanges = new HashMap<>();
        final Set<Integer> completedChunkKeys = new HashSet<>();
        final String topicName = topicName();
        final Consumer<SourceRecord> collectRecord = record -> {
            if (topicName.equalsIgnoreCase(record.topic())) {
                final int key = Integer.parseInt(((Struct) record.key()).getString(pkFieldName()));
                final int value = extractFieldValue(record);
                assertThat(completedChunkKeys).as("resume must not repeat completed chunks (PK %s)", key).doesNotContain(key);
                assertThat(key).isBetween(1, ROW_COUNT);
                assertThat(value).as("value for PK %s", key).isEqualTo(key - 1);
                assertThat(((Struct) record.value()).getString(Envelope.FieldName.OPERATION))
                        .isEqualTo(Envelope.Operation.READ.code());
                VerifyRecord.isValid(record);
                dbChanges.put(key, value);
            }
        };
        consumeRecords(100, collectRecord);

        final var mBeanServer = ManagementFactory.getPlatformMBeanServer();
        final var metrics = getSnapshotMetricsObjectName("mongodb", "mongo1");
        sendPauseSignal();
        Awaitility.await("snapshot pause acknowledged").atMost(30, TimeUnit.SECONDS)
                .until(() -> Boolean.TRUE.equals(mBeanServer.getAttribute(metrics, "SnapshotPaused")));

        final Object pausedChunk = mBeanServer.getAttribute(metrics, "ChunkId");
        assertThat(pausedChunk).isNotNull();
        Awaitility.await("snapshot remains paused").during(500, TimeUnit.MILLISECONDS).atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(mBeanServer.getAttribute(metrics, "SnapshotPaused")).isEqualTo(true);
                    assertThat(mBeanServer.getAttribute(metrics, "ChunkId")).isEqualTo(pausedChunk);
                });
        final int pausedChunkFrom = BsonArray.parse((String) mBeanServer.getAttribute(metrics, "ChunkFrom")).get(0).asInt32().getValue();
        // Pause allows the current chunk to finish; its records can still be queued for delivery.
        Awaitility.await("paused chunk delivered").pollInSameThread().atMost(30, TimeUnit.SECONDS)
                .until(() -> {
                    consumeAvailableRecords(collectRecord);
                    return dbChanges.containsKey(pausedChunkFrom);
                });
        assertThat(dbChanges.size()).isBetween(1, ROW_COUNT - 1);

        // Only the boundary chunk may be repeated. Earlier chunks must retain their progress.
        dbChanges.keySet().stream().filter(key -> key < pausedChunkFrom).forEach(completedChunkKeys::add);
        assertThat(completedChunkKeys).isNotEmpty();

        sendResumeSignal();
        Awaitility.await("snapshot resume acknowledged").atMost(30, TimeUnit.SECONDS)
                .until(() -> Boolean.FALSE.equals(mBeanServer.getAttribute(metrics, "SnapshotPaused")));

        // A resumed chunk can repeat keys already received before the pause.
        Awaitility.await("all snapshot keys").pollInSameThread().atMost(60, TimeUnit.SECONDS)
                .until(() -> {
                    consumeAvailableRecords(collectRecord);
                    return dbChanges.size() == ROW_COUNT;
                });
        assertThat(dbChanges).hasSize(ROW_COUNT);
        for (int key = 1; key <= ROW_COUNT; key++) {
            assertThat(dbChanges).containsEntry(key, key - 1);
        }
    }

    @Test
    void insertInsertWatermarkingStrategy() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();

        startConnector();

        waitForConnectorToStart();

        insertAdditionalData();

        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        assertCloseEventCount(closeEventCount -> assertThat(closeEventCount).isNotZero());

    }

    @Test
    void insertDeleteWatermarkingStrategy() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector(x -> x.with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_WATERMARKING_STRATEGY, "insert_delete")
                .with(CommonConnectorConfig.TOMBSTONES_ON_DELETE, false)); // Remove tombstone to avoid failure of VerifyRecord.isValid

        sendAdHocSnapshotSignal();

        insertAdditionalData();

        final int expectedRecordCount = ROW_COUNT * 2;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);

        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        assertCloseEventCount(closeEventCount -> assertThat(closeEventCount).isZero());
    }

    @Test
    @FixFor({ "DBZ-7138", "DBZ-9232" })
    public void executeIncrementalSnapshotWithAdditionalCondition() throws Exception {
        Testing.Print.enable();

        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);
        populateDataCollection(dataCollectionNames().get(1));
        startConnector();
        waitForConnectorToStart();

        waitForStreamingRunning("mongodb", "mongo1", getStreamingNamespace(), "0");

        sendAdHocSnapshotSignalWithAdditionalConditions(
                Map.of(fullDataCollectionNames().get(1), "{ aa: { $lt: 250 } }"),
                fullDataCollectionNames().get(1));

        final int expectedRecordCount = 250;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount, topicNames().get(1));
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }

        assertThat(interceptor.containsMessage("No data returned by the query, incremental snapshotting of table 'dbA.c2' finished")).isTrue();
        assertCloseEventCount(closeEventCount -> assertThat(closeEventCount).isNotZero());
    }

    @Test
    @FixFor("DBZ-9232")
    public void executeIncrementalSnapshotWithAdditionalCondition2() throws Exception {
        // Testing.Print.enable();

        final LogInterceptor interceptor = new LogInterceptor(MongoDbIncrementalSnapshotChangeEventSource.class);
        populateDataCollection(dataCollectionNames().get(1));
        startConnector();
        waitForConnectorToStart();

        waitForStreamingRunning("mongodb", "mongo1", getStreamingNamespace(), "0");

        sendAdHocSnapshotSignalWithAdditionalConditions(
                Map.of(fullDataCollectionNames().get(1), "{ aa: 250 }"),
                fullDataCollectionNames().get(1));

        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(1, topicNames().get(1));
        assertThat(dbChanges).contains(entry(251, 250));

        assertThat(interceptor.containsMessage("No data returned by the query, incremental snapshotting of table 'dbA.c2' finished")).isTrue();
        assertCloseEventCount(closeEventCount -> assertThat(closeEventCount).isNotZero());
    }

    private void assertCloseEventCount(Consumer<Long> consumer) {

        try (var client = TestHelper.connect(mongo)) {

            MongoDatabase db = client.getDatabase(DATABASE_NAME);

            MongoCollection<Document> collection = db.getCollection("signals");
            Document filter = new Document();
            filter.put("type", "snapshot-window-close");

            consumer.accept(collection.countDocuments(filter));
        }
    }

    protected void sendAdHocSnapshotSignalAndWait(String... collectionIds) throws Exception {
        // Sends the adhoc snapshot signal and waits for the signal event to have been received
        if (collectionIds.length == 0) {
            sendAdHocSnapshotSignal();
        }
        else {
            sendAdHocSnapshotSignal(collectionIds);
        }

        Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> {
            final AtomicBoolean result = new AtomicBoolean(false);
            consumeAvailableRecords(r -> {
                if (r.topic().endsWith(SIGNAL_COLLECTION_NAME)) {
                    result.set(true);
                }
            });
            return result.get();
        });
    }

    protected void sendAdHocSnapshotStopSignalAndWait(String... collectionIds) throws Exception {
        sendAdHocSnapshotStopSignal(collectionIds);

        // Wait for stop signal received and at least one incremental snapshot record
        Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> {
            final AtomicBoolean stopSignal = new AtomicBoolean(false);
            consumeAvailableRecords(r -> {
                if (r.topic().endsWith(SIGNAL_COLLECTION_NAME)) {
                    final String after = ((Struct) r.value()).getString(Envelope.FieldName.AFTER);
                    if (after != null) {
                        final String type = Document.parse(after).getString("type");
                        if (StopSnapshot.NAME.equals(type)) {
                            stopSignal.set(true);
                        }
                    }
                }
            });
            return stopSignal.get();
        });
    }

    protected boolean consumeAnyRemainingIncrementalSnapshotEventsAndCheckForStopMessage(LogInterceptor interceptor, String stopMessage) throws Exception {
        // When an incremental snapshot is stopped, there may be some residual open/close events that
        // have been written concurrently to the signal table after the stop signal. We want to make
        // sure that those have all been read before stopping the connector.
        final AtomicBoolean stopMessageFound = new AtomicBoolean(false);
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .pollDelay(5, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(() -> {
                    if (interceptor.containsMessage(stopMessage)) {
                        stopMessageFound.set(true);
                    }
                    // The stop is only applied at the next window close, so wait for it before draining
                    final int consumed = consumeAvailableRecords(r -> {
                    });
                    return stopMessageFound.get() && consumed == 0;
                });
        return stopMessageFound.get();
    }

    @Test
    @FixFor("dbz#1533")
    public void shouldNotGetStuckOnInvalidAdditionalCondition() throws Exception {
        // Testing.Print.enable();

        populateDataCollection();
        startConnector();

        // Send a snapshot signal with a malformed additional condition.
        // MongoDB's Document.parse() will throw a JsonParseException inside readChunk()
        // when it tries to use the condition for the max-key query.
        // The connector should NOT get stuck and should remain responsive.
        insertDocuments("dbA", "signals",
                Document.parse("{\"type\": \"execute-snapshot\", \"payload\": {"
                        + "\"type\": \"INCREMENTAL\","
                        + "\"data-collections\": [\"" + fullDataCollectionName() + "\"],"
                        + "\"additional-conditions\": [{\"data-collection\": \"" + fullDataCollectionName() + "\", \"filter\": \"(THIS IS NOT VALID BSON)\"}]}}"));

        // Wait to ensure the signal is processed
        waitForAvailableRecords(waitTimeForRecords(), TimeUnit.SECONDS);

        // Send a VALID snapshot signal to prove the connector is still functional
        sendAdHocSnapshotSignal();

        final int expectedRecordCount = ROW_COUNT;
        final Map<Integer, Integer> dbChanges = consumeMixedWithIncrementalSnapshot(expectedRecordCount);
        for (int i = 0; i < expectedRecordCount; i++) {
            assertThat(dbChanges).contains(entry(i + 1, i));
        }
    }

    @Test
    @FixFor("debezium/dbz#1339")
    public void stoppingSingleCollectionShouldReportAbortedWithSignalId() throws Exception {
        final String startSignalId = "ad-hoc-start";
        final String stopSignalId = "ad-hoc-stop";

        // We will use chunk size of 1 to have very small batches to guarantee that when we stop
        // we are still within the incremental snapshot rather than it being performed with one
        // round trip to the database
        populateDataCollection();
        // The connector is started here rather than through startConnector(), which asserts that no
        // records are available: with the sink channel enabled a notification about the skipped
        // initial snapshot is emitted as soon as the connector starts.
        final Configuration config = config()
                .with(CommonConnectorConfig.INCREMENTAL_SNAPSHOT_CHUNK_SIZE, 1)
                .with(CommonConnectorConfig.NOTIFICATION_ENABLED_CHANNELS, "sink")
                .with(SinkNotificationChannel.NOTIFICATION_TOPIC, "io.debezium.notification")
                .build();
        start(connectorClass(), config, loggingCompletion());
        waitForConnectorToStart();
        waitForAvailableRecords(5, TimeUnit.SECONDS);

        sendAdHocSnapshotSignalWithId(startSignalId, fullDataCollectionName());

        // Every wait is bounded so that a missing notification fails the test instead of hanging it
        final Duration maxWait = Duration.ofSeconds(waitTimeForRecords() * 30L);

        // Wait until the snapshot emits data, so the collection is the current one when the stop arrives
        final SourceRecords dataRecords = consumeRecordsByTopicUntil((recordsConsumed, record) -> topicName().equals(record.topic()), maxWait);
        assertThat(dataRecords.recordsForTopic(topicName()))
                .as("snapshot data records on %s received within %s", topicName(), maxWait)
                .isNotEmpty();

        sendAdHocSnapshotStopSignalWithId(stopSignalId, fullDataCollectionName());

        // The snapshot may finish before the stop is processed, so either ABORTED or COMPLETED ends it
        final List<Struct> notifications = incrementalSnapshotNotifications(consumeRecordsByTopicUntil(incrementalSnapshotFinished(), maxWait));
        final List<String> types = notifications.stream().map(s -> s.getString("type")).collect(Collectors.toList());

        assertThat(types).as("incremental snapshot notification types received within %s", maxWait)
                .containsAnyOf("ABORTED", "COMPLETED");

        if (!types.contains("ABORTED")) {
            // The snapshot finished before the stop took effect; the completion still carries the start signal id
            final Struct completedNotification = notifications.stream()
                    .filter(s -> s.getString("type").equals("COMPLETED"))
                    .findFirst().get();
            assertThat(completedNotification.getString("id")).isEqualTo(startSignalId);

            // A stopped snapshot must not report COMPLETED followed by ABORTED, so keep reading briefly to
            // tell that apart from a stop that arrived too late; ABORTED would follow in the same chunk
            final Duration drainWait = Duration.ofSeconds(waitTimeForRecords() * 3L);
            final List<String> laterTypes = incrementalSnapshotNotifications(consumeRecordsByTopicUntil(incrementalSnapshotAborted(), drainWait))
                    .stream().map(s -> s.getString("type")).collect(Collectors.toList());
            assertThat(laterTypes).as("incremental snapshot notification types received after COMPLETED").doesNotContain("ABORTED");

            Assumptions.abort("Incremental snapshot completed before the stop signal was processed");
        }

        // Consuming stops at the first ABORTED or COMPLETED, so a COMPLETED sent alongside ABORTED is caught
        // by the branch above, which is taken when COMPLETED comes first
        final Struct abortedNotification = notifications.stream()
                .filter(s -> s.getString("type").equals("ABORTED"))
                .findFirst().get();

        // The correlation id comes from the signal that started the snapshot, not from the one that stopped it
        assertThat(abortedNotification.getString("id")).isEqualTo(startSignalId);
    }

    private static BiPredicate<Integer, SourceRecord> incrementalSnapshotFinished() {
        return (recordsConsumed, record) -> record.topic().equals("io.debezium.notification") &&
                ((Struct) record.value()).getString("aggregate_type").equals(IncrementalSnapshotNotificationService.INCREMENTAL_SNAPSHOT) &&
                List.of("ABORTED", "COMPLETED").contains(((Struct) record.value()).getString("type"));
    }

    private static BiPredicate<Integer, SourceRecord> incrementalSnapshotAborted() {
        return (recordsConsumed, record) -> record.topic().equals("io.debezium.notification") &&
                ((Struct) record.value()).getString("aggregate_type").equals(IncrementalSnapshotNotificationService.INCREMENTAL_SNAPSHOT) &&
                ((Struct) record.value()).getString("type").equals("ABORTED");
    }

    private static List<Struct> incrementalSnapshotNotifications(SourceRecords records) {
        final List<SourceRecord> notificationRecords = records.recordsForTopic("io.debezium.notification");
        if (notificationRecords == null) {
            return List.of();
        }
        return notificationRecords.stream()
                .map(s -> ((Struct) s.value()))
                .filter(s -> s.getString("aggregate_type").equals(IncrementalSnapshotNotificationService.INCREMENTAL_SNAPSHOT))
                .collect(Collectors.toList());
    }

    @Override
    protected int getMaximumEnqueuedRecordCount() {
        return ROW_COUNT * 3;
    }
}
