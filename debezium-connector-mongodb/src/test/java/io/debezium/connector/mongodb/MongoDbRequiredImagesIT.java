/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static io.debezium.junit.EqualityCheck.LESS_THAN;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ChangeStreamPreAndPostImagesOptions;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.data.Envelope;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.junit.logging.LogInterceptor;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;

@SkipWhenDatabaseVersion(check = LESS_THAN, major = 6, reason = "Required pre- and post-images require MongoDB 6.0 or newer.")
public class MongoDbRequiredImagesIT extends AbstractMongoConnectorIT {

    private static final String DATABASE = "requiredImages";
    private static final String COLLECTION = "documents";
    private static final String EXCLUDED_COLLECTION = "excluded";
    private static final String TOPIC = "mongo." + DATABASE + "." + COLLECTION;

    static Stream<Arguments> imagePolicies() {
        return Stream.of("deployment", "database", "collection").flatMap(scope -> Stream.of(
                Arguments.of(scope, "off", "off", null, null),
                Arguments.of(scope, "off", "lookup", null, "updateLookup"),
                Arguments.of(scope, "off", "post_image", null, "whenAvailable"),
                Arguments.of(scope, "off", "post_image_required", null, "required"),
                Arguments.of(scope, "when_available", "off", "whenAvailable", null),
                Arguments.of(scope, "when_available", "lookup", "whenAvailable", "updateLookup"),
                Arguments.of(scope, "when_available", "post_image", "whenAvailable", "whenAvailable"),
                Arguments.of(scope, "when_available", "post_image_required", "whenAvailable", "required"),
                Arguments.of(scope, "required", "off", "required", null),
                Arguments.of(scope, "required", "lookup", "required", "updateLookup"),
                Arguments.of(scope, "required", "post_image", "required", "whenAvailable"),
                Arguments.of(scope, "required", "post_image_required", "required", "required")));
    }

    @ParameterizedTest
    @MethodSource("imagePolicies")
    void shouldSendImagePoliciesToMongoDb(String scope, String preImage, String postImage, String expectedPreImage, String expectedFullDocument) {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, scope.equals("collection") ? DATABASE + "." + COLLECTION : DATABASE)
                .build();
        assertChangeStreamOptions(expectedPreImage, expectedFullDocument);
    }

    @ParameterizedTest
    @CsvSource({
            ", , , updateLookup",
            "change_streams, post_image, , ",
            "change_streams_update_full, , , updateLookup",
            "change_streams_update_full, post_image, , whenAvailable",
            "change_streams_with_pre_image, post_image, whenAvailable, ",
            "change_streams_update_full_with_pre_image, , whenAvailable, updateLookup",
            "change_streams_update_full_with_pre_image, post_image, whenAvailable, whenAvailable"
    })
    void shouldSendLegacyImagePoliciesToMongoDb(String captureMode, String fullUpdate, String expectedPreImage, String expectedFullDocument) {
        final var builder = TestHelper.getConfiguration(mongo).edit()
                .with(MongoDbConnectorConfig.COLLECTION_INCLUDE_LIST, DATABASE + "." + COLLECTION);
        if (captureMode != null) {
            builder.with(MongoDbConnectorConfig.CAPTURE_MODE, captureMode);
        }
        if (fullUpdate != null) {
            builder.with(MongoDbConnectorConfig.CAPTURE_MODE_FULL_UPDATE_TYPE, fullUpdate);
        }
        config = builder.build();
        assertChangeStreamOptions(expectedPreImage, expectedFullDocument);
    }

    private void assertChangeStreamOptions(String expectedPreImage, String expectedFullDocument) {
        final var options = new AtomicReference<BsonDocument>();
        final var settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(mongo.getConnectionString()))
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (event.getCommandName().equals("aggregate")) {
                            final var firstStage = event.getCommand().getArray("pipeline").get(0).asDocument();
                            if (firstStage.containsKey("$changeStream")) {
                                // The event document is only valid during the callback, so keep a copy.
                                options.set(firstStage.getDocument("$changeStream").clone());
                            }
                        }
                    }
                }).build();
        try (var client = MongoClients.create(settings)) {
            createCollection(client.getDatabase(DATABASE), true);
            try (var ignored = MongoUtils.openChangeStream(client, new MongoDbTaskContext(config)).cursor()) {
                assertThat(options.get()).isNotNull();
                if (expectedPreImage == null) {
                    assertThat(options.get()).doesNotContainKey("fullDocumentBeforeChange");
                }
                else {
                    assertThat(options.get().getString("fullDocumentBeforeChange").getValue()).isEqualTo(expectedPreImage);
                }
                if (expectedFullDocument == null) {
                    assertThat(options.get()).doesNotContainKey("fullDocument");
                }
                else {
                    assertThat(options.get().getString("fullDocument").getValue()).isEqualTo(expectedFullDocument);
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "required, post_image",
            "when_available, post_image_required",
            "required, post_image_required"
    })
    void shouldConsumeSnapshotAndAllOperations(String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage);
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, true);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            collection.insertOne(document(1, 0));
            start(MongoDbConnector.class, config);
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.READ, null, document(1, 0));
            waitForStreamingRunning("mongodb", "mongo");

            collection.insertOne(document(2, 0));
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            collection.replaceOne(new Document("_id", 1), document(1, 2));
            collection.deleteOne(new Document("_id", 1));
            final var records = consumeRecordsByTopic(5).recordsForTopic(TOPIC);
            assertThat(records).hasSize(5);
            assertImage(records.get(0), Envelope.Operation.CREATE, null, document(2, 0));
            assertImage(records.get(1), Envelope.Operation.UPDATE, document(1, 0), document(1, 1));
            assertImage(records.get(2), Envelope.Operation.UPDATE, document(1, 1), document(1, 2));
            assertImage(records.get(3), Envelope.Operation.DELETE, document(1, 2), null);
            assertThat(records.get(4).value()).isNull();
        }
    }

    @Test
    void shouldKeepInsertAndReplaceDocumentsWhenImagesAreOff() throws Exception {
        config = imageConfiguration("off", "off");
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, false);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            collection.insertOne(document(1, 0));
            start(MongoDbConnector.class, config);
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.READ, null, document(1, 0));
            waitForStreamingRunning("mongodb", "mongo");

            collection.insertOne(document(2, 0));
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.CREATE, null, document(2, 0));
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.UPDATE, null, null);
            collection.replaceOne(new Document("_id", 1), document(1, 2));
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.UPDATE, null, document(1, 2));
            collection.deleteOne(new Document("_id", 1));
            final var records = consumeRecordsByTopic(2).recordsForTopic(TOPIC);
            assertImage(records.get(0), Envelope.Operation.DELETE, null, null);
            assertThat(records.get(1).value()).isNull();
        }
    }

    @Test
    void shouldReturnEachRequiredPostImageWhenResuming() throws Exception {
        config = imageConfiguration("required", "post_image_required");
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, true);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            consumeRecordsByTopic(1);
            stopConnector();

            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 2)));
            start(MongoDbConnector.class, config);
            final var records = consumeRecordsByTopic(2).recordsForTopic(TOPIC);
            assertImage(records.get(0), Envelope.Operation.UPDATE, document(1, 0), document(1, 1));
            assertImage(records.get(1), Envelope.Operation.UPDATE, document(1, 1), document(1, 2));
        }
    }

    @ParameterizedTest
    @CsvSource({
            "required, post_image, false",
            "when_available, post_image_required, false",
            "required, post_image_required, false",
            "required, post_image, true",
            "when_available, post_image_required, true",
            "required, post_image_required, true"
    })
    void shouldFailOnMissingImageWhileStreaming(String preImage, String postImage, boolean disableAtRuntime) throws Exception {
        config = imageConfiguration(preImage, postImage);
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, disableAtRuntime);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            final var failure = startExpectingFailure();
            waitForStreamingRunning("mongodb", "mongo");
            // An INSERT is valid even when required images are not enabled. Consuming it also establishes the cursor.
            collection.insertOne(document(1, 0));
            final var insert = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            if (disableAtRuntime) {
                setImagesEnabled(database, false);
            }
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));

            assertMissingImageFailure(failure.get(30, TimeUnit.SECONDS));
            stopConnector();
            assertNoRecordsToConsume();
            assertThat(readLastCommittedOffset(config, insert.sourcePartition()))
                    .containsEntry(SourceInfo.RESUME_TOKEN, insert.sourceOffset().get(SourceInfo.RESUME_TOKEN));
        }
    }

    @ParameterizedTest
    @CsvSource({
            "required, post_image",
            "when_available, post_image_required",
            "required, post_image_required"
    })
    void shouldFailOnHistoricalMissingImageEvenAfterReenablingPapi(String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.SNAPSHOT_MODE, "when_needed")
                .build();
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, true);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            final var insert = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            stopConnector();
            final var offset = readLastCommittedOffset(config, insert.sourcePartition());

            setImagesEnabled(database, false);
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            setImagesEnabled(database, true);
            final var failure = startExpectingFailure();
            assertMissingImageFailure(failure.get(30, TimeUnit.SECONDS));
            stopConnector();
            assertNoRecordsToConsume();
            assertThat(readLastCommittedOffset(config, insert.sourcePartition())).isEqualTo(offset);
        }
    }

    @ParameterizedTest
    @CsvSource({
            "deployment, required, off",
            "deployment, off, post_image_required",
            "database, required, post_image_required"
    })
    void shouldFailOnExcludedCollectionWithoutImagesWhenUserStagesRunFirst(String scope, String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, DATABASE)
                .with(MongoDbConnectorConfig.CURSOR_PIPELINE_ORDER, "user_first")
                .with(MongoDbConnectorConfig.CURSOR_PIPELINE, "[{\"$replaceRoot\": {\"newRoot\": \"$$ROOT\"}}]")
                .with(MongoDbConnectorConfig.SNAPSHOT_MODE, "when_needed")
                .build();
        try (var client = connect()) {
            createCollection(client.getDatabase(DATABASE), true);
            final var collection = client.getDatabase(DATABASE).getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            final var excluded = createExcludedCollection(client, scope);
            final var failure = startExpectingFailure();
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            final var insert = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            Awaitility.await("Captured insert offset is committed")
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(readLastCommittedOffset(config, insert.sourcePartition()))
                            .containsEntry(SourceInfo.RESUME_TOKEN, insert.sourceOffset().get(SourceInfo.RESUME_TOKEN)));

            excluded.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            assertMissingImageFailure(failure.get(30, TimeUnit.SECONDS));
            stopConnector();
            assertNoRecordsToConsume();
            assertThat(readLastCommittedOffset(config, insert.sourcePartition()))
                    .containsEntry(SourceInfo.RESUME_TOKEN, insert.sourceOffset().get(SourceInfo.RESUME_TOKEN));
        }
    }

    @ParameterizedTest
    @CsvSource({
            "deployment, collection.include.list, excludedImages, excluded, required, off, false",
            "deployment, collection.include.list, excludedImages, excluded, off, post_image_required, false",
            "database, collection.include.list, requiredImages, excluded, required, post_image_required, false",
            "database, collection.include.list, requiredImages, documents_old, required, post_image_required, false",
            "deployment, collection.exclude.list, excludedImages, excluded, required, post_image_required, false",
            "deployment, database.include.list, excludedImages, excluded, required, post_image_required, false",
            "deployment, database.exclude.list, excludedImages, excluded, required, post_image_required, false",
            "deployment, collection.include.list, excludedImages, excluded, required, post_image_required, true"
    })
    void shouldFilterExcludedCollectionWithoutImagesWithRegexFilters(String scope, String filter, String excludedDatabase, String excludedCollection,
                                                                     String preImage, String postImage, boolean inTransaction)
            throws Exception {
        final var filterValue = switch (filter) {
            case "collection.include.list" -> DATABASE + "." + COLLECTION;
            case "collection.exclude.list" -> excludedDatabase + "." + excludedCollection;
            case "database.include.list" -> DATABASE;
            default -> excludedDatabase;
        };
        config = TestHelper.getConfiguration(mongo).edit()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "mongo")
                .with(filter, filterValue)
                .with(MongoDbConnectorConfig.CAPTURE_MODE_PRE_IMAGE, preImage)
                .with(MongoDbConnectorConfig.CAPTURE_MODE_POST_IMAGE, postImage)
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, DATABASE)
                .with(MongoDbConnectorConfig.FILTERS_MATCH_MODE, "regex")
                .with(MongoDbConnectorConfig.POLL_INTERVAL_MS, 10)
                .build();
        try (var client = connect()) {
            createCollection(client.getDatabase(DATABASE), true);
            final var collection = client.getDatabase(DATABASE).getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            final var excluded = createExcludedCollection(client.getDatabase(excludedDatabase), excludedCollection);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            consumeRecordsByTopic(1);

            final var filterById = new Document("_id", 1);
            final var update = new Document("$set", new Document("value", 1));
            if (inTransaction) {
                try (var session = client.startSession()) {
                    session.withTransaction(() -> {
                        excluded.updateOne(session, filterById, update);
                        return collection.updateOne(session, filterById, update);
                    });
                }
            }
            else {
                excluded.updateOne(filterById, update);
                collection.updateOne(filterById, update);
            }
            final var record = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            assertThat(record.topic()).isEqualTo(TOPIC);
            assertImage(record, Envelope.Operation.UPDATE,
                    preImage.equals("required") ? document(1, 0) : null,
                    postImage.equals("post_image_required") ? document(1, 1) : null);
            stopConnector();
            assertNoRecordsToConsume();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "collection, regex, required, post_image_required",
            "deployment, literal, required, post_image_required",
            "deployment, regex, when_available, post_image",
            "deployment, regex, required, post_image_required"
    })
    void shouldFilterExcludedCollectionWithoutImages(String scope, String matchMode, String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, scope.equals("collection") ? DATABASE + "." + COLLECTION : DATABASE)
                .with(MongoDbConnectorConfig.FILTERS_MATCH_MODE, matchMode)
                .build();
        try (var client = connect()) {
            createCollection(client.getDatabase(DATABASE), true);
            final var collection = client.getDatabase(DATABASE).getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            final var excluded = createExcludedCollection(client, scope);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            consumeRecordsByTopic(1);

            excluded.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            final var update = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            assertThat(update.topic()).isEqualTo(TOPIC);
            assertImage(update, Envelope.Operation.UPDATE, document(1, 0), document(1, 1));
            stopConnector();
            assertNoRecordsToConsume();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "deployment, required, off",
            "deployment, off, post_image_required",
            "database, required, off",
            "database, off, post_image_required"
    })
    void shouldResumePastHistoricalExcludedUpdateWithRegexFilter(String scope, String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, DATABASE)
                .with(MongoDbConnectorConfig.FILTERS_MATCH_MODE, "regex")
                .with(MongoDbConnectorConfig.SNAPSHOT_MODE, "when_needed")
                .build();
        try (var client = connect()) {
            createCollection(client.getDatabase(DATABASE), true);
            final var collection = client.getDatabase(DATABASE).getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            final var excluded = createExcludedCollection(client, scope);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            final var insert = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            stopConnector();
            assertThat(readLastCommittedOffset(config, insert.sourcePartition()))
                    .containsEntry(SourceInfo.RESUME_TOKEN, insert.sourceOffset().get(SourceInfo.RESUME_TOKEN));

            // The saved resume token is before the excluded update, so MongoDB reads it again when resuming.
            excluded.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            start(MongoDbConnector.class, config);
            final var update = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
            assertThat(update.topic()).isEqualTo(TOPIC);
            assertImage(update, Envelope.Operation.UPDATE,
                    preImage.equals("required") ? document(1, 0) : null,
                    postImage.equals("post_image_required") ? document(1, 1) : null);
            stopConnector();
            assertNoRecordsToConsume();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "deployment, regex, user_first, true, required, off, , 1",
            "database, literal, user_first, true, off, post_image_required, , 1",
            "deployment, regex, user_first, true, , , post_image_required, 1",
            "deployment, regex, user_first, true, , off, post_image_required, 0",
            "deployment, regex, user_first, false, required, post_image_required, , 0",
            "deployment, regex, internal_first, true, required, post_image_required, , 0",
            "collection, regex, user_first, true, required, post_image_required, , 0",
            "deployment, regex, user_first, true, when_available, post_image, , 0",
            "deployment, regex, user_first, true, , , , 0",
            "deployment, regex, user_only, true, required, post_image_required, , 0"
    })
    void shouldWarnAtEachStartForRequiredImagesWithUserStagesFirst(String scope, String matchMode, String pipelineOrder, boolean userPipeline,
                                                                   String preImage, String postImage, String legacyPostImage, int warningsPerStart)
            throws Exception {
        final var builder = TestHelper.getConfiguration(mongo).edit()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "mongo")
                .with(MongoDbConnectorConfig.COLLECTION_INCLUDE_LIST, DATABASE + "." + COLLECTION)
                .with(MongoDbConnectorConfig.CAPTURE_SCOPE, scope)
                .with(MongoDbConnectorConfig.CAPTURE_TARGET, scope.equals("collection") ? DATABASE + "." + COLLECTION : DATABASE)
                .with(MongoDbConnectorConfig.FILTERS_MATCH_MODE, matchMode)
                .with(MongoDbConnectorConfig.CURSOR_PIPELINE_ORDER, pipelineOrder)
                .with(MongoDbConnectorConfig.POLL_INTERVAL_MS, 10);
        if (userPipeline) {
            builder.with(MongoDbConnectorConfig.CURSOR_PIPELINE, "[{\"$match\": {\"ns.coll\": \"" + COLLECTION + "\"}}]");
        }
        if (preImage != null) {
            builder.with(MongoDbConnectorConfig.CAPTURE_MODE_PRE_IMAGE, preImage);
        }
        if (postImage != null) {
            builder.with(MongoDbConnectorConfig.CAPTURE_MODE_POST_IMAGE, postImage);
        }
        if (legacyPostImage != null) {
            builder.with(MongoDbConnectorConfig.CAPTURE_MODE, "change_streams_update_full")
                    .with(MongoDbConnectorConfig.CAPTURE_MODE_FULL_UPDATE_TYPE, legacyPostImage);
        }
        config = builder.build();
        final var interceptor = LogInterceptor.forClass(MongoDbConnectorTask.class);
        try (var client = connect()) {
            createCollection(client.getDatabase(DATABASE), true);
            final var collection = client.getDatabase(DATABASE).getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            for (var starts = 1; starts <= 2; starts++) {
                start(MongoDbConnector.class, config);
                waitForStreamingRunning("mongodb", "mongo");
                collection.insertOne(document(starts, 0));
                assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.CREATE, null, document(starts, 0));
                stopConnector();

                assertThat(interceptor.getLoggingEvents("Required images are enabled with cursor.pipeline.order=user_first"))
                        .hasSize(starts * warningsPerStart)
                        .allSatisfy(event -> {
                            assertThat(event.getLevel()).isEqualTo(Level.WARN);
                            assertThat(event.getFormattedMessage()).contains("capture.scope=" + scope);
                        });
            }
        }
        finally {
            ((Logger) LoggerFactory.getLogger(MongoDbConnectorTask.class)).detachAppender(interceptor);
            interceptor.stop();
        }
    }

    @Test
    void shouldContinueWithoutImagesWhenAvailable() throws Exception {
        config = imageConfiguration("when_available", "post_image");
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            createCollection(database, false);
            final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
            start(MongoDbConnector.class, config);
            waitForStreamingRunning("mongodb", "mongo");
            collection.insertOne(document(1, 0));
            consumeRecordsByTopic(1);
            collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
            assertImage(consumeRecordsByTopic(1).allRecordsInOrder().get(0), Envelope.Operation.UPDATE, null, null);
        }
    }

    @ParameterizedTest
    @CsvSource({ "required, post_image", "when_available, post_image_required" })
    void shouldFailWhenRecordedImagesExpire(String preImage, String postImage) throws Exception {
        config = imageConfiguration(preImage, postImage).edit()
                .with(MongoDbConnectorConfig.SNAPSHOT_MODE, "when_needed")
                .build();
        try (var client = connect()) {
            final var database = client.getDatabase(DATABASE);
            final var admin = client.getDatabase("admin");
            final var previousOptions = admin.runCommand(new Document("getClusterParameter", "changeStreamOptions"))
                    .getList("clusterParameters", Document.class).get(0).get("preAndPostImages", Document.class);
            try {
                createCollection(database, true);
                final var collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.MAJORITY);
                final var uuid = database.listCollections().filter(new Document("name", COLLECTION)).first().get("info", Document.class).get("uuid");
                // Match the change stream's read concern before considering the images unavailable.
                final var images = client.getDatabase("config").getCollection("system.preimages").withReadConcern(ReadConcern.MAJORITY);
                final var imageFilter = new Document("_id.nsUUID", uuid);

                start(MongoDbConnector.class, config);
                waitForStreamingRunning("mongodb", "mongo");
                // A full truncation marker lets MongoDB 8.0 remove these images without waiting for more changes.
                collection.insertOne(document(1, 0).append("payload", "a".repeat(2 * 1024 * 1024)));
                final var insert = consumeRecordsByTopic(1).allRecordsInOrder().get(0);
                stopConnector();
                final var offset = readLastCommittedOffset(config, insert.sourcePartition());
                collection.updateOne(new Document("_id", 1), new Document("$set", new Document("value", 1)));
                assertThat(images.countDocuments(imageFilter)).isPositive();
                admin.runCommand(new Document("setClusterParameter", new Document("changeStreamOptions",
                        new Document("preAndPostImages", new Document("expireAfterSeconds", 1)))));
                Awaitility.await("Recorded change stream images expire")
                        .atMost(60, TimeUnit.SECONDS)
                        .until(() -> images.countDocuments(imageFilter) == 0);

                final var failure = startExpectingFailure();
                assertMissingImageFailure(failure.get(30, TimeUnit.SECONDS));
                stopConnector();
                assertNoRecordsToConsume();
                assertThat(readLastCommittedOffset(config, insert.sourcePartition())).isEqualTo(offset);
            }
            finally {
                admin.runCommand(new Document("setClusterParameter", new Document("changeStreamOptions",
                        new Document("preAndPostImages", previousOptions))));
            }
        }
    }

    private Configuration imageConfiguration(String preImage, String postImage) {
        return TestHelper.getConfiguration(mongo).edit()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "mongo")
                .with(MongoDbConnectorConfig.COLLECTION_INCLUDE_LIST, DATABASE + "." + COLLECTION)
                .with("capture.mode.pre.image", preImage)
                .with("capture.mode.post.image", postImage)
                .with(MongoDbConnectorConfig.POLL_INTERVAL_MS, 10)
                .build();
    }

    private CompletableFuture<Throwable> startExpectingFailure() {
        final var failure = new CompletableFuture<Throwable>();
        start(MongoDbConnector.class, config, (success, message, error) -> {
            if (!success) {
                failure.complete(error);
            }
        });
        return failure;
    }

    private static void assertMissingImageFailure(Throwable failure) {
        assertThat(failure).isNotNull();
        Throwable cause = failure;
        while (cause != null) {
            assertThat(cause).isNotInstanceOf(RetriableException.class);
            if (cause instanceof MongoException mongoException && mongoException.getCode() == 47) {
                assertThat(mongoException.getMessage()).contains("image");
                return;
            }
            cause = cause.getCause();
        }
        throw new AssertionError("Expected MongoDB's missing image error", failure);
    }

    private static void createCollection(MongoDatabase database, boolean imagesEnabled) {
        database.createCollection(COLLECTION, new CreateCollectionOptions()
                .changeStreamPreAndPostImagesOptions(new ChangeStreamPreAndPostImagesOptions(imagesEnabled)));
    }

    private static MongoCollection<Document> createExcludedCollection(MongoClient client, String scope) {
        // A database-scoped stream must see the excluded collection; use another database only for deployment scope.
        return createExcludedCollection(client.getDatabase(scope.equals("deployment") ? "excludedImages" : DATABASE), EXCLUDED_COLLECTION);
    }

    private static MongoCollection<Document> createExcludedCollection(MongoDatabase database, String name) {
        database.createCollection(name, new CreateCollectionOptions()
                .changeStreamPreAndPostImagesOptions(new ChangeStreamPreAndPostImagesOptions(false)));
        final var collection = database.getCollection(name).withWriteConcern(WriteConcern.MAJORITY);
        collection.insertOne(document(1, 0));
        return collection;
    }

    private static void setImagesEnabled(MongoDatabase database, boolean enabled) {
        database.runCommand(new Document("collMod", COLLECTION)
                .append("changeStreamPreAndPostImages", new Document("enabled", enabled)));
    }

    private static Document document(int id, int value) {
        return new Document("_id", id).append("value", value).append("unchanged", "payload");
    }

    private static void assertImage(SourceRecord record, Envelope.Operation operation, Document before, Document after) {
        final var value = (Struct) record.value();
        assertThat(value.getString(Envelope.FieldName.OPERATION)).isEqualTo(operation.code());
        assertThat(parseImage(value.getString("before"))).isEqualTo(before);
        assertThat(parseImage(value.getString("after"))).isEqualTo(after);
    }

    private static Document parseImage(String image) {
        return image == null ? null : Document.parse(image);
    }
}
