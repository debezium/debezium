/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.connector.common.DebeziumHeaders;
import io.debezium.data.Envelope;
import io.debezium.data.Envelope.Operation;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.signal.SignalProcessor;
import io.debezium.pipeline.signal.channels.SourceSignalChannel;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.ChangeEventCreator;
import io.debezium.pipeline.spi.ChangeRecordEmitter;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.pipeline.txmetadata.TransactionStructMaker;
import io.debezium.pipeline.txmetadata.spi.TransactionMetadataFactory;
import io.debezium.processors.PostProcessorRegistry;
import io.debezium.relational.DefaultRelationalMetadataFactory;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.schema.DataCollectionFilters;
import io.debezium.schema.DataCollectionSchema;
import io.debezium.schema.DatabaseSchema;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.spi.topic.TopicNamingStrategy;

/**
 * The {@link DebeziumHeaders#DEBEZIUM_EVENT_POSITION_HEADER} header of the streaming change events.
 */
@ExtendWith(MockitoExtension.class)
class EventDispatcherEventPositionTest {

    private static final Schema KEY_SCHEMA = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
    private static final Schema VALUE_SCHEMA = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();

    @Mock
    private Partition partition;
    @Mock
    private DataCollectionId dataCollectionId;
    @Mock
    private RelationalDatabaseConnectorConfig config;
    @Mock
    private TopicNamingStrategy<DataCollectionId> topicNamingStrategy;
    @Mock
    private DatabaseSchema<DataCollectionId> databaseSchema;
    @Mock
    private ChangeEventQueue<DataChangeEvent> queue;
    @Mock
    private DataCollectionFilters.DataCollectionFilter<DataCollectionId> filter;
    @Mock
    private EventMetadataProvider eventMetadataProvider;
    @Mock
    private SchemaNameAdjuster schemaNameAdjuster;
    @Mock
    private SignalProcessor<Partition, ?> signalProcessor;
    @Mock
    private SourceSignalChannel sourceSignalChannel;
    @Mock
    private CdcSourceTaskContext taskContext;
    @Mock
    private TransactionMetadataFactory transactionMetadataFactory;
    @Mock
    private TransactionStructMaker transactionStructMaker;
    @Mock
    private SourceInfoStructMaker<AbstractSourceInfo> sourceInfoStructMaker;
    @Mock
    private ServiceRegistry serviceRegistry;
    @Mock
    private PostProcessorRegistry postProcessorRegistry;
    @Mock
    private TableSchema tableSchema;
    @Mock
    private Envelope envelope;
    @Mock
    private OffsetContext offset;

    private final List<SourceRecord> dispatched = new ArrayList<>();
    private final ChangeEventCreator changeEventCreator = record -> {
        dispatched.add(record);
        return mock(DataChangeEvent.class);
    };

    @BeforeEach
    void setUp() {
        lenient().when(config.getServiceRegistry()).thenReturn(serviceRegistry);
        lenient().when(config.getRelationalMetadataFactory()).thenReturn(DefaultRelationalMetadataFactory.INSTANCE);
        lenient().when(serviceRegistry.tryGetService(PostProcessorRegistry.class)).thenReturn(postProcessorRegistry);
        lenient().when(config.getSourceInfoStructMaker()).thenReturn(sourceInfoStructMaker);
        lenient().when(sourceInfoStructMaker.schema()).thenReturn(SchemaBuilder.struct().build());
        lenient().when(config.supportsOperationFiltering()).thenReturn(true);
        lenient().when(config.getSkippedOperations()).thenReturn(EnumSet.noneOf(Operation.class));
        lenient().when(signalProcessor.getSignalChannel(any())).thenReturn(sourceSignalChannel);
        lenient().when(config.getTransactionMetadataFactory()).thenReturn(transactionMetadataFactory);
        lenient().when(transactionMetadataFactory.getTransactionStructMaker()).thenReturn(transactionStructMaker);
        lenient().when(config.isEmitTombstoneOnDelete()).thenReturn(true);
        lenient().when(filter.isIncluded(any())).thenReturn(true);
        lenient().when(databaseSchema.schemaFor(any())).thenReturn(tableSchema);
        lenient().when(tableSchema.id()).thenReturn(new TableId("inventory", null, "customers"));
        lenient().when(tableSchema.keySchema()).thenReturn(KEY_SCHEMA);
        lenient().when(tableSchema.getEnvelopeSchema()).thenReturn(envelope);
        lenient().when(envelope.schema()).thenReturn(VALUE_SCHEMA);
        lenient().when(topicNamingStrategy.dataChangeTopic(any())).thenReturn("topic");
        lenient().when(partition.getSourcePartition()).thenReturn(Map.of("server", "inventory"));
        lenient().doReturn(Map.of("lsn", 100)).when(offset).getOffset();
        lenient().when(offset.getEventPosition()).thenReturn(Optional.of("lsn=100"));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void addsThePositionToTheStreamingEventsAndTheirTombstones() throws InterruptedException {
        when(config.isEventPositionEnabled()).thenReturn(true);

        dispatcher().dispatchDataChangeEvent(partition, dataCollectionId, emitter(Operation.DELETE));

        assertThat(dispatched).hasSize(2);
        assertThat(position(dispatched.get(0))).isEqualTo("1|{server=inventory}|lsn=100");
        assertThat(dispatched.get(1).value()).isNull();
        assertThat(position(dispatched.get(1))).isEqualTo("1|{server=inventory}|lsn=100#1");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void addsNoPositionUnlessEnabled() throws InterruptedException {
        when(config.isEventPositionEnabled()).thenReturn(false);

        dispatcher().dispatchDataChangeEvent(partition, dataCollectionId, emitter(Operation.CREATE));

        assertThat(dispatched).hasSize(1);
        assertThat(position(dispatched.get(0))).isNull();
    }

    private EventDispatcher<Partition, DataCollectionId> dispatcher() {
        return new EventDispatcher<>(config, topicNamingStrategy, databaseSchema, queue, filter, changeEventCreator, eventMetadataProvider,
                schemaNameAdjuster, signalProcessor, new DebeziumHeaderProducer(taskContext));
    }

    private ChangeRecordEmitter<Partition> emitter(Operation operation) {
        return new ChangeRecordEmitter<>() {
            @Override
            public void emitChangeRecords(DataCollectionSchema schema, Receiver<Partition> receiver) throws InterruptedException {
                final Struct key = new Struct(KEY_SCHEMA).put("id", 1);
                final Struct value = new Struct(VALUE_SCHEMA).put("id", 1);
                receiver.changeRecord(partition, schema, operation, key, value, offset, new ConnectHeaders());
            }

            @Override
            public Partition getPartition() {
                return partition;
            }

            @Override
            public OffsetContext getOffset() {
                return offset;
            }

            @Override
            public Operation getOperation() {
                return operation;
            }
        };
    }

    private static String position(SourceRecord record) {
        final Header header = record.headers().lastWithName(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER);
        return header == null ? null : (String) header.value();
    }
}
