/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import static io.debezium.openlineage.dataset.DatasetMetadata.TABLE_DATASET_TYPE;
import static io.debezium.openlineage.dataset.DatasetMetadata.DataStore.DATABASE;
import static io.debezium.openlineage.dataset.DatasetMetadata.DatasetKind.OUTPUT;

import java.util.List;

import org.apache.kafka.connect.sink.SinkRecord;
import org.hibernate.StatelessSession;
import org.hibernate.dialect.DatabaseVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.common.DebeziumTaskState;
import io.debezium.connector.jdbc.dialect.DatabaseDialect;
import io.debezium.connector.jdbc.relational.TableDescriptor;
import io.debezium.dlq.ErrorReporter;
import io.debezium.metadata.CollectionId;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.openlineage.DebeziumOpenLineageEmitter;
import io.debezium.openlineage.dataset.DatasetMetadata;
import io.debezium.sink.AbstractChangeEventSink;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.batch.Batch;
import io.debezium.sink.batch.BatchRecord;
import io.debezium.sink.spi.ChangeEventSink;
import io.debezium.sink.spi.SinkProgressListener;

/**
 * A {@link ChangeEventSink} for a JDBC relational database.
 *
 * @author Chris Cranford
 */
public class JdbcChangeEventSink extends AbstractChangeEventSink implements ChangeEventSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(JdbcChangeEventSink.class);

    private final JdbcSinkConnectorConfig config;
    private final DatabaseDialect dialect;
    private final StatelessSession session;

    private final RecordWriter recordWriter;
    private final SinkProgressListener progressListener;

    public JdbcChangeEventSink(JdbcSinkConnectorConfig config, StatelessSession session, DatabaseDialect dialect, RecordWriter recordWriter,
                               ConnectorContext connectorContext, SinkProgressListener progressListener, ErrorReporter errorReporter) {
        super(config, errorReporter, connectorContext);
        this.config = config;
        this.dialect = dialect;
        this.session = session;
        this.recordWriter = recordWriter;
        this.progressListener = progressListener;

        final DatabaseVersion version = this.dialect.getVersion();
        LOGGER.info("Database version {}.{}.{}", version.getMajor(), version.getMinor(), version.getMicro());
    }

    @Override
    protected DebeziumSinkRecord createSinkRecord(SinkRecord kafkaSinkRecord) {
        return new JdbcKafkaSinkRecord(kafkaSinkRecord, config);
    }

    private DatasetMetadata extractDatasetMetadata(TableDescriptor tableDescriptor) {

        List<DatasetMetadata.FieldDefinition> fieldDefinitions = tableDescriptor.getColumns().stream()
                .map(c -> new DatasetMetadata.FieldDefinition(c.getColumnName(), c.getTypeName(), ""))
                .toList();
        return new DatasetMetadata(getIdentifier(tableDescriptor), OUTPUT, TABLE_DATASET_TYPE, DATABASE, fieldDefinitions);
    }

    private String getIdentifier(TableDescriptor tableDescriptor) {

        return tableDescriptor.getId().toFullIdentiferString();
    }

    @Override
    protected void doWriteBatch(Batch batch) {
        recordWriter.write(batch);

        batch.stream()
                .map(BatchRecord::collectionId)
                .distinct()
                .forEach(collectionId -> {
                    try {
                        TableDescriptor table = session.doReturningWork(conn -> dialect.readTable(conn, collectionId));
                        if (table != null) {
                            DebeziumOpenLineageEmitter.emit(connectorContext(), DebeziumTaskState.RUNNING, List.of(extractDatasetMetadata(table)));
                        }
                    }
                    catch (Exception e) {
                        LOGGER.debug("Could not emit OpenLineage event for collection '{}'", collectionId, e);
                    }
                });
    }

    @Override
    protected void recordReported(DebeziumSinkRecord record, RuntimeException cause) {
        progressListener.errantRecordsReported(1);
    }

    @Override
    protected void recordFiltered(DebeziumSinkRecord record) {
        progressListener.filtered();
    }

    @Override
    protected boolean isRetriableWriteException(RuntimeException exception) {
        return dialect.isCommunicationException(exception);
    }

    @Override
    public void close() {
        if (session != null && session.isOpen()) {
            LOGGER.info("Closing session.");
            session.close();
        }
        else {
            LOGGER.info("Session already closed.");
        }
    }

    public CollectionId getCollectionId(String collectionName) {
        return dialect.getCollectionId(collectionName);
    }
}
