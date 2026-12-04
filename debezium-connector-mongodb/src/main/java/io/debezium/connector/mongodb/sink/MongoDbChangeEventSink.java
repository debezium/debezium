/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.sink;

import static io.debezium.openlineage.dataset.DatasetMetadata.TABLE_DATASET_TYPE;
import static io.debezium.openlineage.dataset.DatasetMetadata.DataStore.DATABASE;
import static io.debezium.openlineage.dataset.DatasetMetadata.DatasetKind.OUTPUT;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.connect.sink.SinkRecord;
import org.bson.BsonDocument;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoConnectionPoolClearedException;
import com.mongodb.MongoException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoNamespace;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoServerUnavailableException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.bulk.WriteConcernError;
import com.mongodb.client.model.WriteModel;
import com.mongodb.internal.operation.CommandOperationHelper;

import io.debezium.DebeziumDataException;
import io.debezium.connector.common.DebeziumTaskState;
import io.debezium.connector.mongodb.connection.client.MongoDbClient;
import io.debezium.connector.mongodb.sink.eventhandler.relational.RelationalEventHandler;
import io.debezium.dlq.ErrorReporter;
import io.debezium.metadata.CollectionId;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.openlineage.DebeziumOpenLineageEmitter;
import io.debezium.openlineage.dataset.DatasetMetadata;
import io.debezium.sink.AbstractChangeEventSink;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.batch.Batch;
import io.debezium.sink.spi.ChangeEventSink;

final class MongoDbChangeEventSink extends AbstractChangeEventSink implements ChangeEventSink, AutoCloseable {

    /**
     * Error codes the driver treats as retryable ({@code CommandOperationHelper.RETRYABLE_ERROR_CODES}, which is private).
     * They describe the cluster state (network, failover, shutdown), never a document.
     */
    private static final Set<Integer> RETRYABLE_BULK_WRITE_ERROR_CODES = Set.of(6, 7, 89, 91, 134, 189, 262, 9001, 10107, 11600, 11602, 13435,
            13436);

    /**
     * Code of a write concern error caused by a write concern timeout ({@code wtimeout}).
     */
    private static final int WRITE_CONCERN_FAILED = 64;

    private final MongoDbSinkConnectorConfig sinkConfig;
    private final MongoDbClient mongoClient;

    private final MongoDbWriter mongoDbWriter;

    MongoDbChangeEventSink(
                           final MongoDbSinkConnectorConfig sinkConfig,
                           final MongoDbClient mongoClient,
                           final ErrorReporter errorReporter, ConnectorContext connectorContext) {
        super(sinkConfig, errorReporter, connectorContext);
        this.sinkConfig = sinkConfig;
        this.mongoClient = mongoClient;
        this.mongoDbWriter = new MongoDbWriter(mongoClient);
    }

    @Override
    protected DebeziumSinkRecord createSinkRecord(SinkRecord kafkaSinkRecord) {
        return new MongoDbSinkRecord(kafkaSinkRecord, sinkConfig);
    }

    @Override
    protected void doWriteBatch(Batch batch) {
        if (batch.isEmpty()) {
            return;
        }

        Map<String, List<WriteModel<BsonDocument>>> groupedByCollection = new LinkedHashMap<>();
        Map<String, MongoDbSinkRecord> firstRecordByCollection = new LinkedHashMap<>();

        for (var batchRecord : batch) {
            MongoDbSinkRecord record = (MongoDbSinkRecord) batchRecord.record();

            if (record.getConversionException() != null) {
                throw new DebeziumDataException(
                        "Failed to convert record from topic '" + record.topicName() + "'",
                        record.getConversionException());
            }

            String collectionName = batchRecord.collectionId().identifier();

            List<WriteModel<BsonDocument>> writeModelListForActualCollection = groupedByCollection.computeIfAbsent(collectionName, k -> new ArrayList<>());
            if (record.isTruncate()) {
                MongoNamespace namespace = new MongoNamespace(sinkConfig.getSinkDatabaseName(), collectionName);
                mongoDbWriter.deleteAll(namespace);
                writeModelListForActualCollection.clear();
                continue;
            }

            WriteModel<BsonDocument> model = record.getWriteModel();
            if (model != null) {
                writeModelListForActualCollection.add(model);
                firstRecordByCollection.putIfAbsent(collectionName, record);
            }
        }

        for (var entry : groupedByCollection.entrySet()) {
            String collectionName = entry.getKey();
            List<WriteModel<BsonDocument>> writeModels = entry.getValue();
            if (!writeModels.isEmpty()) {
                MongoNamespace namespace = new MongoNamespace(sinkConfig.getSinkDatabaseName(), collectionName);
                mongoDbWriter.bulkWriteBatch(namespace, writeModels);
                emitDatasetMetadata(firstRecordByCollection.get(collectionName), namespace);
            }
        }
    }

    public CollectionId getCollectionId(String collectionName) {
        return new CollectionId(collectionName);
    }

    @Override
    protected boolean isRetriableWriteException(RuntimeException exception) {
        Throwable cause = exception;
        while (cause != null) {
            if (cause instanceof MongoBulkWriteException bulkWriteException) {
                // Decided before the labels, which belong to the write concern error: write errors are caused by their
                // documents (duplicate key, validation, ...) unless their codes describe the cluster state
                if (!bulkWriteException.getWriteErrors().isEmpty()) {
                    return bulkWriteException.getWriteErrors().stream()
                            .allMatch(writeError -> RETRYABLE_BULK_WRITE_ERROR_CODES.contains(writeError.getCode()));
                }
                // Only the write concern failed: the writes were applied, but not acknowledged as requested
                return isTransientWriteConcernError(bulkWriteException, bulkWriteException.getWriteConcernError());
            }
            if (cause instanceof MongoWriteConcernException writeConcernException) {
                // Single-document write (deleteMany() for truncates) that only failed because of the write concern
                return isTransientWriteConcernError(writeConcernException, writeConcernException.getWriteConcernError());
            }
            if (cause instanceof MongoException mongoException && hasRetryableErrorLabel(mongoException)) {
                return true;
            }
            if (cause instanceof MongoSocketException // network error, incl. socket timeouts
                    || cause instanceof MongoNotPrimaryException // 10107, 13435, 10058: primary stepped down
                    || cause instanceof MongoNodeIsRecoveringException // 91, 189, 11600, 11602, 13436: shutdown, stepdown, recovery
                    || cause instanceof MongoConnectionPoolClearedException // pool paused after a server error
                    || cause instanceof MongoTimeoutException // server selection or pool checkout, incl. MongoOperationTimeoutException
                    || cause instanceof MongoServerUnavailableException // server left the topology between selection and checkout
                    || cause instanceof MongoInterruptedException) { // task thread interrupted, e.g. on shutdown
                return true;
            }
            cause = cause.getCause();
        }
        return false;
    }

    private static boolean isTransientWriteConcernError(MongoException exception, WriteConcernError writeConcernError) {
        // Retryable write concern errors (stepdown, shutdown, ...) are labelled, a wtimeout is not. Permanent configuration
        // errors such as UnsatisfiableWriteConcern (100) or UnknownReplWriteConcern (79) are neither.
        return hasRetryableErrorLabel(exception)
                || (writeConcernError != null && writeConcernError.getCode() == WRITE_CONCERN_FAILED);
    }

    private static boolean hasRetryableErrorLabel(MongoException exception) {
        return exception.hasErrorLabel(CommandOperationHelper.RETRYABLE_WRITE_ERROR_LABEL) // MongoDB 4.4+;
                || exception.hasErrorLabel(MongoException.RETRYABLE_ERROR_LABEL) // MongoDB 9.0+;
                || exception.hasErrorLabel(MongoException.SYSTEM_OVERLOADED_ERROR_LABEL); // MongoDB 9.0+;
    }

    @Override
    public void close() {
        if (null != mongoClient) {
            mongoClient.close();
        }
    }

    private void emitDatasetMetadata(MongoDbSinkRecord record, MongoNamespace namespace) {
        BsonDocument keyDoc = record.getKeyDoc() != null ? record.getKeyDoc() : new BsonDocument();
        BsonDocument afterDoc = record.getAfterDoc() != null ? record.getAfterDoc() : new BsonDocument();

        BsonDocument changeEvent = RelationalEventHandler.generateUpsertOrReplaceDoc(
                keyDoc, afterDoc, new BsonDocument(), sinkConfig.getColumnNamingStrategy());

        List<DatasetMetadata.FieldDefinition> fieldDefinitions = changeEvent.entrySet().stream()
                .map((entry) -> new DatasetMetadata.FieldDefinition(entry.getKey(), entry.getValue().getBsonType().toString(), ""))
                .toList();

        DebeziumOpenLineageEmitter.emit(connectorContext(),
                DebeziumTaskState.RUNNING,
                List.of(new DatasetMetadata(namespace.getFullName(), OUTPUT, TABLE_DATASET_TYPE, DATABASE, fieldDefinitions)));
    }
}
