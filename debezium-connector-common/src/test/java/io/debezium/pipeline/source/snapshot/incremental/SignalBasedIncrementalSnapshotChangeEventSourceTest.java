/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.actions.snapshotting.CloseIncrementalSnapshotWindow;
import io.debezium.pipeline.signal.actions.snapshotting.OpenIncrementalSnapshotWindow;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.util.Clock;

/**
 * Verifies that the open/close watermark rows written to the signal table carry the id of the
 * signal that requested the snapshot and the data collection the chunk belongs to, and that a
 * window only ever holds rows of that data collection.
 */
@ExtendWith(MockitoExtension.class)
public class SignalBasedIncrementalSnapshotChangeEventSourceTest {

    private static final Column KEY_COLUMN = Column.editor().name("id").jdbcType(Types.INTEGER).position(1).create();
    private static final Schema KEY_SCHEMA = SchemaBuilder.struct().field(KEY_COLUMN.name(), Schema.INT32_SCHEMA).build();

    private final ObjectMapper mapper = new ObjectMapper();

    private JdbcConnection jdbcConnection;
    private List<Map<Integer, String>> signalInserts;
    private SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> source;
    private SignalBasedIncrementalSnapshotContext<TableId> context;

    // The fake database, the rows the source sends and the windows the stream sees
    private final Map<TableId, Table> tables = new HashMap<>();
    private final Map<TableId, List<Integer>> tableKeys = new HashMap<>();
    private final List<Object> sentRows = new ArrayList<>();
    private final List<Window> windows = new ArrayList<>();
    private OffsetContext offsetContext;
    private Object[] currentRow;

    interface TestPartition extends io.debezium.pipeline.spi.Partition {
    }

    @BeforeEach
    public void setUp() throws Exception {
        jdbcConnection = mock(JdbcConnection.class);
        signalInserts = new ArrayList<>();
        when(jdbcConnection.quotedTableIdString(any())).thenReturn("debezium.signal");
        when(jdbcConnection.prepareUpdate(anyString(), any(JdbcConnection.StatementPreparer.class))).thenAnswer(invocation -> {
            final Map<Integer, String> row = new HashMap<>();
            final PreparedStatement statement = mock(PreparedStatement.class);
            doAnswer(setter -> row.put(setter.getArgument(0), setter.getArgument(1)))
                    .when(statement).setString(anyInt(), any());
            invocation.getArgument(1, JdbcConnection.StatementPreparer.class).accept(statement);
            signalInserts.add(row);
            return jdbcConnection;
        });

        source = new SignalBasedIncrementalSnapshotChangeEventSource<>(config(), jdbcConnection, null, null, null, null, null, null);
        context = new SignalBasedIncrementalSnapshotContext<>();
        source.context = context;
    }

    private RelationalDatabaseConnectorConfig config() {
        final Configuration configuration = Configuration.create()
                .with(RelationalDatabaseConnectorConfig.SIGNAL_DATA_COLLECTION, "debezium.signal")
                .with(RelationalDatabaseConnectorConfig.TOPIC_PREFIX, "core")
                .build();
        return new RelationalDatabaseConnectorConfig(configuration, null, null, 0, ColumnFilterMode.CATALOG, true) {
            @Override
            protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
                return null;
            }

            @Override
            public String getContextName() {
                return null;
            }

            @Override
            public String getConnectorName() {
                return null;
            }

            @Override
            public EnumeratedValue getSnapshotMode() {
                return null;
            }

            @Override
            public Optional<EnumeratedValue> getSnapshotLockingMode() {
                return Optional.empty();
            }
        };
    }

    @Test
    public void shouldAttributeWatermarksToSignalAndDataCollection() throws Exception {
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("public.a"), List.of(), "");
        context.addDataCollectionNamesToSnapshot("signal-2", List.of("public.b"), List.of(), "");

        context.startNewChunk();
        source.emitWindowOpen(null, null);

        assertThat(signalInserts).hasSize(1);
        assertThat(signalInserts.get(0).get(1)).isEqualTo(context.currentChunkId() + "-open");
        assertThat(signalInserts.get(0).get(2)).isEqualTo(OpenIncrementalSnapshotWindow.NAME);
        JsonNode metadata = mapper.readTree(signalInserts.get(0).get(3));
        assertThat(metadata.get("correlationId").asText()).isEqualTo("signal-1");
        assertThat(metadata.get("dataCollectionId").asText()).isEqualTo("public.a");

        // The queue advances to the next data collection before the close of the current data
        // collection's last chunk is emitted; the close must keep the attribution captured at open.
        final String chunkId = context.currentChunkId();
        context.nextDataCollection();
        source.emitWindowClose(null, null);

        assertThat(signalInserts).hasSize(2);
        assertThat(signalInserts.get(1).get(1)).isEqualTo(chunkId + "-close");
        assertThat(signalInserts.get(1).get(2)).isEqualTo(CloseIncrementalSnapshotWindow.NAME);
        metadata = mapper.readTree(signalInserts.get(1).get(3));
        assertThat(metadata.get("correlationId").asText()).isEqualTo("signal-1");
        assertThat(metadata.get("dataCollectionId").asText()).isEqualTo("public.a");
        assertThat(metadata.get("openWindowTimestamp").asText()).isEqualTo(mapper.readTree(signalInserts.get(0).get(3)).get("openWindowTimestamp").asText());

        // The next chunk belongs to the next data collection, requested by the other signal.
        context.startNewChunk();
        source.emitWindowOpen(null, null);

        assertThat(signalInserts).hasSize(3);
        metadata = mapper.readTree(signalInserts.get(2).get(3));
        assertThat(metadata.get("correlationId").asText()).isEqualTo("signal-2");
        assertThat(metadata.get("dataCollectionId").asText()).isEqualTo("public.b");
    }

    @Test
    public void shouldEmitWatermarksWithoutAttributionWhenCorrelationIdIsUnknown() throws Exception {
        // Snapshots resumed from offsets written by older versions have no per-collection correlation id.
        context.addDataCollectionNamesToSnapshot(null, List.of("public.a"), List.of(), "");

        context.startNewChunk();
        source.emitWindowOpen(null, null);

        final JsonNode metadata = mapper.readTree(signalInserts.get(0).get(3));
        assertThat(metadata.has("correlationId")).isFalse();
        assertThat(metadata.get("dataCollectionId").asText()).isEqualTo("public.a");
    }

    /**
     * A round ends before reading a chunk of another data collection. The empty b has none, so it is passed over.
     */
    @Test
    @FixFor("debezium/dbz#3237")
    public void shouldReadEachChunkInWindowOfItsDataCollection() throws Exception {
        givenTable("public.a", 101, 102);
        givenTable("public.b");
        givenTable("public.c", 301, 302);
        queue("signal-1", "public.a", "public.b");
        queue("signal-2", "public.c");

        snapshot();

        assertThat(windows).containsExactly(
                window("public.a", "signal-1", 101, 102),
                window("public.a", "signal-1"),
                window("public.c", "signal-2", 301, 302),
                window("public.c", "signal-2"));
    }

    /**
     * Two signals may queue the same data collection, so queue entries are told apart by identity.
     */
    @Test
    @FixFor("debezium/dbz#3237")
    public void shouldOpenOwnWindowForDataCollectionQueuedAgain() throws Exception {
        givenTable("public.a", 101, 102);
        queue("signal-1", "public.a");
        queue("signal-2", "public.a");

        snapshot();

        assertThat(windows).containsExactly(
                window("public.a", "signal-1", 101, 102),
                window("public.a", "signal-1"),
                window("public.a", "signal-2", 101, 102),
                window("public.a", "signal-2"));
    }

    private void givenTable(String id, Integer... keys) {
        final TableId tableId = TableId.parse(id);
        tables.put(tableId, Table.editor().tableId(tableId).addColumn(KEY_COLUMN).setPrimaryKeyNames(KEY_COLUMN.name()).create());
        tableKeys.put(tableId, List.of(keys));
    }

    private void queue(String signalId, String... dataCollectionIds) {
        context.addDataCollectionNamesToSnapshot(signalId, List.of(dataCollectionIds), List.of(), "");
    }

    /**
     * Snapshots the queued data collections from the fake database, streaming each window as the connector would.
     */
    @SuppressWarnings("unchecked")
    private void snapshot() throws Exception {
        final ChunkQueryBuilder<TableId> chunkQueryBuilder = mock(ChunkQueryBuilder.class);
        when(chunkQueryBuilder.prepareTable(any(), any())).thenAnswer(invocation -> invocation.getArgument(1));
        when(chunkQueryBuilder.getQueryColumns(any(), any())).thenAnswer(invocation -> invocation.getArgument(1, Table.class).primaryKeyColumns());
        when(chunkQueryBuilder.readTableChunkStatement(any(), any(), any())).thenAnswer(invocation -> chunkStatement(invocation.getArgument(1)));
        when(chunkQueryBuilder.resolveChunkEndPosition(any(), any(), any())).thenAnswer(invocation -> invocation.getArgument(2));
        doReturn(chunkQueryBuilder).when(jdbcConnection).chunkQueryBuilder(any());
        when(jdbcConnection.queryAndMap(any(), any())).thenAnswer(invocation -> maximumKey());
        when(jdbcConnection.rowToArray(any(), any(), any())).thenAnswer(invocation -> currentRow);
        final TableSchema tableSchema = mock(TableSchema.class);
        when(tableSchema.keyFromColumnData(any()))
                .thenAnswer(invocation -> new Struct(KEY_SCHEMA).put(KEY_COLUMN.name(), invocation.getArgument(0, Object[].class)[0]));
        final RelationalDatabaseSchema databaseSchema = mock(RelationalDatabaseSchema.class);
        when(databaseSchema.tableFor(any())).thenAnswer(invocation -> tables.get(invocation.getArgument(0, TableId.class)));
        when(databaseSchema.schemaFor(any())).thenReturn(tableSchema);

        source = new SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId>(config(), jdbcConnection, null, databaseSchema, Clock.SYSTEM,
                mock(SnapshotProgressListener.class), null, mock(NotificationService.class, RETURNS_DEEP_STUBS)) {
            @Override
            protected void sendEvent(TestPartition partition, EventDispatcher<TestPartition, TableId> dispatcher, OffsetContext offsetContext, Object[] row) {
                sentRows.add(row[0]);
            }
        };
        source.context = context;
        offsetContext = mock(OffsetContext.class);
        doReturn(context).when(offsetContext).getIncrementalSnapshotContext();

        source.readChunk(null, offsetContext);
        streamAll();
    }

    private Object[] maximumKey() {
        return tableKeys.get((TableId) context.currentDataCollectionId().getId()).stream().max(Integer::compare).map(key -> new Object[]{ key }).orElse(null);
    }

    /**
     * Returns all rows past the chunk position, so a table is read in one round and found finished in the next.
     */
    private PreparedStatement chunkStatement(Table table) throws SQLException {
        final Object[] position = context.chunkEndPosititon();
        final Integer maximumKey = (Integer) context.maximumKey().orElseThrow()[0];
        final Iterator<Integer> keys = tableKeys.get(table.id()).stream()
                .filter(key -> (position == null || key > (Integer) position[0]) && key <= maximumKey)
                .iterator();
        final ResultSet resultSet = mock(ResultSet.class, RETURNS_DEEP_STUBS);
        when(resultSet.next()).thenAnswer(invocation -> {
            currentRow = keys.hasNext() ? new Object[]{ keys.next() } : null;
            return currentRow != null;
        });
        final PreparedStatement statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenReturn(resultSet);
        return statement;
    }

    /**
     * Plays the stream: streaming a close sends the rows of its window and starts the next round.
     */
    private void streamAll() throws Exception {
        for (int i = 0; i < signalInserts.size(); i++) {
            assertThat(i).as("signal rows streamed, the rounds should have ended by now").isLessThan(50);
            final Map<Integer, String> signal = signalInserts.get(i);
            if (CloseIncrementalSnapshotWindow.NAME.equals(signal.get(2))) {
                sentRows.clear();
                source.closeWindow(null, signal.get(1), offsetContext);
                final JsonNode metadata = mapper.readTree(signal.get(3));
                windows.add(new Window(metadata.path("dataCollectionId").asText(null), metadata.path("correlationId").asText(null), List.copyOf(sentRows)));
            }
        }
    }

    private static Window window(String dataCollectionId, String correlationId, Object... rows) {
        return new Window(dataCollectionId, correlationId, List.of(rows));
    }

    private record Window(String dataCollectionId, String correlationId, List<Object> rows) {
    }
}
