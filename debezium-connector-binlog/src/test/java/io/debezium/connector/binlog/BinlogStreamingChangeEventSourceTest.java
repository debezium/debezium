/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.security.KeyStore;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;

import org.apache.kafka.connect.source.SourceConnector;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import com.github.shyiko.mysql.binlog.network.SSLSocketFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig.EventProcessingFailureHandlingMode;
import io.debezium.config.Configuration;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.binlog.BinlogConnectorConfig.SecureConnectionMode;
import io.debezium.connector.binlog.event.StreamingTransactionPayloadEventData;
import io.debezium.connector.binlog.event.TransactionPayloadEventReader;
import io.debezium.connector.binlog.jdbc.BinlogConnectorConnection;
import io.debezium.connector.binlog.jdbc.ConnectionConfiguration;
import io.debezium.connector.binlog.metrics.BinlogStreamingChangeEventSourceMetrics;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotContext;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;

/**
 * Unit tests for {@link BinlogStreamingChangeEventSource}, in particular
 * {@link BinlogStreamingChangeEventSource#getBinlogSslSocketFactory} and the handling of compressed transactions that
 * cannot be read completely.
 */
public class BinlogStreamingChangeEventSourceTest {

    private static final TableId TABLE_ID = new TableId("db", null, "t");

    private final EventDispatcher<BinlogPartition, TableId> eventDispatcher = mock();
    private final ErrorHandler errorHandler = mock();

    @Test
    @FixFor("debezium/dbz#2655")
    public void shouldTreatBlankKeystoreAndTruststorePathsAsUnset() {
        final ConnectionConfiguration connectionConfig = mock(ConnectionConfiguration.class);
        when(connectionConfig.sslKeyStore()).thenReturn("");
        when(connectionConfig.sslTrustStore()).thenReturn("");

        final BinlogConnectorConnection connection = mock(BinlogConnectorConnection.class);
        when(connection.getSessionVariableForSslVersion()).thenReturn("TLSv1.2");
        when(connection.connectionConfig()).thenReturn(connectionConfig);

        final SSLSocketFactory factory = newSource(SSLMode.PREFERRED)
                .getBinlogSslSocketFactory(mock(BinlogConnectorConfig.class), connection);

        // A blank path is treated as unset, so no keystore is loaded and the task is not failed.
        assertThat(factory).isNotNull();
        verify(connection, never()).loadKeyStore(any(), any());
    }

    @Test
    @FixFor("debezium/dbz#2655")
    public void shouldLoadKeystoreWhenPathIsConfigured() throws Exception {
        final KeyStore emptyKeyStore = KeyStore.getInstance("JKS");
        emptyKeyStore.load(null, null);

        final ConnectionConfiguration connectionConfig = mock(ConnectionConfiguration.class);
        when(connectionConfig.sslKeyStore()).thenReturn("/path/to/keystore");
        when(connectionConfig.sslTrustStore()).thenReturn("");

        final BinlogConnectorConnection connection = mock(BinlogConnectorConnection.class);
        when(connection.getSessionVariableForSslVersion()).thenReturn("TLSv1.2");
        when(connection.connectionConfig()).thenReturn(connectionConfig);
        when(connection.loadKeyStore(any(), any())).thenReturn(emptyKeyStore);

        newSource(SSLMode.PREFERRED)
                .getBinlogSslSocketFactory(mock(BinlogConnectorConfig.class), connection);

        verify(connection, times(1)).loadKeyStore(eq("/path/to/keystore"), any());
    }

    @Test
    public void shouldSkipRestOfUnreadableCompressedTransactionAndContinueWithNextOne() throws Exception {
        final TestOffsetContext offsetContext = new TestOffsetContext();
        final BinaryLogClient.EventListener listener = startStreaming(EventProcessingFailureHandlingMode.WARN, offsetContext);

        listener.onEvent(unreadableAfter(begin(), insert(1), insert(2)));

        verifyDispatchedRows(2);
        // A restart must not return to the skipped transaction
        assertThat(offsetContext.getOffset().get(BinlogSourceInfo.BINLOG_POSITION_OFFSET_KEY)).isEqualTo(200L);
        assertThat(offsetContext.eventsToSkipUponRestart()).isZero();

        listener.onEvent(readable(begin(), insert(3), insert(4), insert(5), xid()));

        verifyDispatchedRows(2 + 3);
        verify(errorHandler, never()).setProducerThrowable(any());
    }

    @Test
    public void shouldNotSkipEventsOfNextTransactionWhenRestartedInUnreadableCompressedTransaction() throws Exception {
        // More events were processed before the restart than can be read now, so some are left to skip
        final TestOffsetContext offsetContext = new TestOffsetContext();
        offsetContext.setInitialSkips(10, 0);
        final BinaryLogClient.EventListener listener = startStreaming(EventProcessingFailureHandlingMode.WARN, offsetContext);

        listener.onEvent(unreadableAfter(begin(), insert(1), insert(2)));

        verifyDispatchedRows(0);

        listener.onEvent(readable(begin(), insert(3), insert(4), insert(5), xid()));

        verifyDispatchedRows(3);
        verify(errorHandler, never()).setProducerThrowable(any());
    }

    @Test
    public void shouldStopAtUnreadableCompressedTransactionWhenFailureHandlingModeIsFail() throws Exception {
        final TestOffsetContext offsetContext = new TestOffsetContext();
        final BinaryLogClient.EventListener listener = startStreaming(EventProcessingFailureHandlingMode.FAIL, offsetContext);

        listener.onEvent(unreadableAfter(begin(), insert(1), insert(2)));
        listener.onEvent(readable(begin(), insert(3), insert(4), insert(5), xid()));

        verify(errorHandler, times(1)).setProducerThrowable(any(DebeziumException.class));
        // Only the events before the failure
        verifyDispatchedRows(2);
    }

    /**
     * Starts streaming with a binlog client that never connects.
     *
     * @return the listener that receives the binlog events
     */
    private BinaryLogClient.EventListener startStreaming(EventProcessingFailureHandlingMode mode, TestOffsetContext offsetContext)
            throws InterruptedException {
        final BinlogConnectorConfig config = mock();
        when(config.getEventProcessingFailureHandlingMode()).thenReturn(mode);
        when(config.getConfig()).thenReturn(Configuration.empty());
        when(config.getLogicalName()).thenReturn("test");
        when(config.getSkippedOperations()).thenReturn(EnumSet.noneOf(Envelope.Operation.class));
        when(config.getServiceRegistry()).thenReturn(mock(ServiceRegistry.class));

        final BinlogDatabaseSchema schema = mock();
        when(schema.getTableId(anyLong())).thenReturn(TABLE_ID);
        when(schema.schemaFor(TABLE_ID)).thenReturn(mock(TableSchema.class));

        final BinaryLogClient client = mock();
        final TestSource source = new TestSource(config, eventDispatcher, errorHandler, schema, client);
        source.eventTimestamp = Instant.EPOCH;
        source.setEffectiveOffsetContext(offsetContext);
        // The context is not running, so this returns after the event listeners have been registered
        source.execute(mock(ChangeEventSourceContext.class), mock(BinlogPartition.class), offsetContext);

        final ArgumentCaptor<BinaryLogClient.EventListener> listeners = ArgumentCaptor.forClass(BinaryLogClient.EventListener.class);
        verify(client, atLeastOnce()).registerEventListener(listeners.capture());
        return listeners.getAllValues().get(0);
    }

    private void verifyDispatchedRows(int count) throws InterruptedException {
        verify(eventDispatcher, times(count)).dispatchDataChangeEvent(any(), eq(TABLE_ID), any());
    }

    /**
     * Creates a compressed transaction at binlog position 100 to 200 that cannot be read any further after the given events.
     */
    private static Event unreadableAfter(Event... events) {
        final TransactionPayloadEventReader reader = mock();
        final Iterator<Event> iterator = List.of(events).iterator();
        when(reader.next()).thenAnswer(invocation -> {
            if (iterator.hasNext()) {
                return iterator.next();
            }
            throw new DebeziumException("Corrupt payload");
        });
        return payload(reader, 200);
    }

    /**
     * Creates a compressed transaction at binlog position 200 to 300 with the given events.
     */
    private static Event readable(Event... events) {
        final TransactionPayloadEventReader reader = mock();
        final Iterator<Event> iterator = List.of(events).iterator();
        when(reader.next()).thenAnswer(invocation -> iterator.hasNext() ? iterator.next() : null);
        return payload(reader, 300);
    }

    private static Event payload(TransactionPayloadEventReader reader, long nextPosition) {
        final StreamingTransactionPayloadEventData data = mock();
        when(data.openEventReader()).thenReturn(reader);
        final Event event = event(EventType.TRANSACTION_PAYLOAD, data);
        final EventHeaderV4 header = event.getHeader();
        header.setEventLength(100);
        header.setNextPosition(nextPosition);
        return event;
    }

    private static Event begin() {
        final QueryEventData data = new QueryEventData();
        data.setSql("BEGIN");
        return event(EventType.QUERY, data);
    }

    private static Event insert(int id) {
        final WriteRowsEventData data = new WriteRowsEventData();
        data.setRows(List.<Serializable[]> of(new Serializable[]{ id }));
        return event(EventType.EXT_WRITE_ROWS, data);
    }

    private static Event xid() {
        return event(EventType.XID, new XidEventData());
    }

    private static Event event(EventType type, EventData data) {
        final EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        return new Event(header, data);
    }

    private static BinlogStreamingChangeEventSource<?, ?> newSource(SSLMode sslMode) {
        final BinlogStreamingChangeEventSource<?, ?> source = mock(BinlogStreamingChangeEventSource.class, CALLS_REAL_METHODS);
        doReturn(sslMode).when(source).sslModeFor(any());
        return source;
    }

    private static class TestOffsetContext extends BinlogOffsetContext<BinlogSourceInfo> {

        TestOffsetContext() {
            super(null, true, new TransactionContext(), new SignalBasedIncrementalSnapshotContext<>(), new BinlogSourceInfo(sourceInfoConfig()));
            setBinlogStartPoint("binlog.000001", 100);
        }

        private static BinlogConnectorConfig sourceInfoConfig() {
            final BinlogConnectorConfig config = mock();
            when(config.getSourceInfoStructMaker()).thenReturn(mock(SourceInfoStructMaker.class));
            return config;
        }
    }

    /**
     * The real event handling without the parts that are specific to a database.
     */
    private static class TestSource extends BinlogStreamingChangeEventSource<BinlogPartition, TestOffsetContext> {

        TestSource(BinlogConnectorConfig config, EventDispatcher<BinlogPartition, TableId> dispatcher, ErrorHandler errorHandler,
                   BinlogDatabaseSchema schema, BinaryLogClient client) {
            super(config, mock(BinlogConnectorConnection.class), dispatcher, errorHandler, Clock.SYSTEM, mock(BinlogTaskContext.class), schema,
                    mock(BinlogStreamingChangeEventSourceMetrics.class), mock(SnapshotterService.class), client);
        }

        @Override
        protected void setEventTimestamp(Event event, long eventTs) {
        }

        @Override
        protected Class<? extends SourceConnector> getConnectorClass() {
            return SourceConnector.class;
        }

        @Override
        protected void handleGtidEvent(BinlogPartition partition, TestOffsetContext offsetContext, Event event, Predicate<String> gtidSourceFilter) {
        }

        @Override
        protected void handleRecordingQuery(TestOffsetContext offsetContext, Event event) {
        }

        @Override
        protected EventType getIncludeQueryEventType() {
            return EventType.ROWS_QUERY;
        }

        @Override
        protected EventType getGtidEventType() {
            return EventType.GTID;
        }

        @Override
        protected void initializeGtidSet(String value) {
        }

        @Override
        protected SSLMode sslModeFor(SecureConnectionMode mode) {
            return SSLMode.DISABLED;
        }
    }
}
