/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Pattern;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.junit.relational.TestRelationalDatabaseConfig;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalPayload;
import io.debezium.pipeline.signal.actions.snapshotting.AdditionalCondition;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.AbstractPartition;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.ExtendedMetadata;
import io.debezium.relational.ExtendedMetadata.ExtendedColumn;
import io.debezium.relational.ExtendedMetadata.ExtendedTable;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.RelationalMetadataFactory;
import io.debezium.relational.RelationalTableFilters;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.Tables;
import io.debezium.util.Clock;

/**
 * Tests for {@link AbstractIncrementalSnapshotChangeEventSource} that drive the source through its
 * public entry points with a mocked environment, covering behaviour that cannot be reproduced in a
 * connector integration test.
 */
@ExtendWith(MockitoExtension.class)
public class AbstractIncrementalSnapshotChangeEventSourceTest {

    interface TestPartition extends Partition {
    }

    private static final TableId CHUNK_TABLE_ID = new TableId("public", null, "a");

    private JdbcConnection jdbcConnection;
    private OffsetContext offsetContext;
    private SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> source;
    private SnapshotProgressListener<TestPartition> progressListener;
    private NotificationService<TestPartition, OffsetContext> notificationService;
    private PreparedStatement chunkStatement;
    private ResultSet chunkResultSet;
    private ResultSetMetaData chunkResultSetMetaData;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception {
        jdbcConnection = mock(JdbcConnection.class);
        progressListener = mock(SnapshotProgressListener.class);
        notificationService = mock(NotificationService.class, RETURNS_DEEP_STUBS);
        offsetContext = mock(OffsetContext.class);
        source = newSource(null);
    }

    private SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> newSource(RelationalDatabaseSchema databaseSchema) {
        return newSource(databaseSchema, true);
    }

    private SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> newSource(RelationalDatabaseSchema databaseSchema,
                                                                                              boolean useCatalogBeforeSchema) {
        return new SignalBasedIncrementalSnapshotChangeEventSource<>(config(useCatalogBeforeSchema), jdbcConnection, null, databaseSchema, null, progressListener, null,
                notificationService);
    }

    /**
     * A source that opts into the PostgreSQL rollback recovery, the same way the PostgreSQL sources do.
     */
    private SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> rollbackRequiredSource() {
        return new SignalBasedIncrementalSnapshotChangeEventSource<>(config(true), jdbcConnection, null, null, null, progressListener, null,
                notificationService) {
            @Override
            protected boolean requiresRollbackAfterChunkFailure() {
                return true;
            }
        };
    }

    /**
     * Puts a snapshot of the given data collections in progress on {@link #offsetContext}.
     */
    private SignalBasedIncrementalSnapshotContext<TableId> snapshotInProgressOf(String... dataCollectionIds) {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of(dataCollectionIds), List.of(), "");
        doReturn(context).when(offsetContext).getIncrementalSnapshotContext();
        return context;
    }

    @Test
    @FixFor("dbz#2275")
    public void shouldCloseConnectionWhenChunkReadFailsWithNonTransientConnectionError() throws Exception {
        // A snapshot with a single pending data collection so that readChunk proceeds past its
        // guard clauses and starts reading a chunk.
        snapshotInProgressOf("public.a");

        // The server has closed the connection: the first JDBC call while reading the chunk fails
        // with a non-transient connection error.
        when(jdbcConnection.commit()).thenThrow(new SQLNonTransientConnectionException("connection closed by server"));

        source.readChunk(null, offsetContext);

        // The dead connection must be closed so it is re-opened on the next chunk read.
        verify(jdbcConnection).close();
    }

    @Test
    @FixFor("dbz#2275")
    public void shouldNotCloseConnectionWhenChunkReadFailsWithOtherSqlError() throws Exception {
        snapshotInProgressOf("public.a");

        // A generic (potentially transient) SQL error is not a broken connection and must not cause
        // the connection to be discarded.
        when(jdbcConnection.commit()).thenThrow(new SQLException("transient failure"));

        source.readChunk(null, offsetContext);

        verify(jdbcConnection, never()).close();
    }

    @Test
    @FixFor("debezium/dbz#2843")
    @MockitoSettings(strictness = Strictness.LENIENT) // the offset context stubbed in setUp is not needed here
    public void shouldReadTableSchemaThroughConfiguredMetadataFactory() throws Exception {
        final TableId tableId = new TableId(null, "public", "a");
        final RelationalDatabaseConnectorConfig config = new TestRelationalDatabaseConfig(config(true).getConfig(), null, null, 0) {
            @Override
            public RelationalMetadataFactory getRelationalMetadataFactory() {
                return ExtendedMetadata.ExtendedRelationalMetadataFactory.INSTANCE;
            }
        };
        // Stands in for the JDBC metadata read: the table is created through the Tables instance the
        // source hands in, which is what decides the table type.
        final JdbcConnection connection = new JdbcConnection(config.getJdbcConfig(), c -> null, "\"", "\"") {
            @Override
            public void readSchema(Tables tables, String catalogName, String schemaName, Tables.TableFilter tableFilter,
                                   Tables.ColumnNameFilter columnFilter, boolean removeTablesNotFoundInJdbc) {
                tables.overwriteTable(tableId, List.of(ExtendedMetadata.column("id", "eu")), List.of("id"), null, List.of());
            }
        };
        final SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> factorySource = new SignalBasedIncrementalSnapshotChangeEventSource<>(
                config, connection, null, null, null, progressListener, null, notificationService);

        final Table table = factorySource.readSchemaForTable(tableId);

        assertThat(table).isInstanceOf(ExtendedTable.class);
        assertThat(table.columnWithName("id")).isInstanceOf(ExtendedColumn.class);
    }

    /**
     * Stopping a snapshot must empty the queue even when lookup keys and declared table IDs differ in case.
     */
    @ParameterizedTest(name = "started with \"{0}\"")
    @ValueSource(strings = { ".*", "testdb\\..*", "testdb\\.mytable", "testdb.MyTable", "testdb.MYTABLE" })
    @FixFor("dbz#1563")
    public void shouldStopSnapshotOfMixedCaseTableWhenTableIdsAreCaseInsensitive(String startedWith) throws Exception {
        final SignalBasedIncrementalSnapshotContext<TableId> context = pausedSnapshotContext();
        source = newSource(caseInsensitiveSchemaContaining(new TableId("testdb", null, "MyTable")));

        startSnapshotOf(startedWith);
        assertThat(context.snapshotRunning()).isTrue();

        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of(".*"));
        source.readChunk(null, offsetContext);

        assertThat(context.snapshotRunning()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldStopSnapshotWhenTableBecomesKnownInAnotherCase() throws Exception {
        final var context = pausedSnapshotContext();
        source = newSource(caseInsensitiveSchemaContaining());
        startSnapshotOf("testdb.mytable");

        final var declared = new TableId("TestDb", null, "MyTable");
        source = newSource(caseInsensitiveSchemaContaining(declared));
        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of(".*"));
        source.readChunk(null, offsetContext);

        assertThat(context.snapshotRunning()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldMatchUnicodePatternsWhenStartingAndStoppingSnapshots() throws Exception {
        final var context = pausedSnapshotContext();
        final var first = new TableId("TestDb", null, "École");
        final var second = new TableId("TestDb", null, "Other");
        source = newSource(caseInsensitiveSchemaContaining(first, second));

        final var pattern = "TESTDB\\.éc.*";
        final var condition = AdditionalCondition.AdditionalConditionBuilder.builder()
                .dataCollection(Pattern.compile(pattern, Pattern.CASE_INSENSITIVE))
                .filter("id > 10")
                .build();
        final var config = SnapshotConfiguration.Builder.builder().dataCollections(List.of("TESTDB\\.ÉC.*", "TestDb.Other"))
                .addCondition(condition).surrogateKey("").build();
        source.addDataCollectionNamesToSnapshot(new SignalPayload<>(null, "signal-1", "execute-snapshot", null, offsetContext, Map.of()), config);

        assertThat(context.getDataCollections()).extracting(DataCollection::getId).containsExactly(first, second);
        assertThat(context.getDataCollections().get(0).getAdditionalCondition()).contains("(id > 10)");
        assertThat(context.getDataCollections().get(1).getAdditionalCondition()).isEmpty();
        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of(pattern));
        source.readChunk(null, offsetContext);

        assertThat(context.getDataCollections()).extracting(DataCollection::getId).containsExactly(second);
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldStopSnapshotOfLiteralTableContainingRegexMetacharacters() throws Exception {
        final var context = pausedSnapshotContext();
        source = newSource(caseInsensitiveSchemaContaining(new TableId("TestDb", null, "Member$History")));
        startSnapshotOf("TestDb.Member$History");
        assertThat(context.snapshotRunning()).isTrue();

        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of("testdb.member$history"));
        source.readChunk(null, offsetContext);

        assertThat(context.snapshotRunning()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldOnlyStopTheRequestedCaseForCaseSensitiveTables() throws Exception {
        final var context = pausedSnapshotContext();
        final var lower = new TableId("testdb", null, "member");
        final var upper = new TableId("testdb", null, "Member");
        source = newSource(schemaFilteredBy(id -> true, false, lower, upper));
        startSnapshotOf("testdb.member", "testdb.Member");

        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of("testdb.Member"));
        source.readChunk(null, offsetContext);

        assertThat(context.getDataCollections()).extracting(DataCollection::getId).containsExactly(lower);
    }

    /**
     * A regular expression that matches none of the data collections known to the database schema is kept
     * as it is, even though it does not parse as a table id. It is up to the snapshot context to skip it,
     * without affecting the other data collections of the signal.
     */
    @Test
    @FixFor("dbz#1563")
    public void shouldSkipRegexMatchingNoTable() throws Exception {
        final SignalBasedIncrementalSnapshotContext<TableId> context = pausedSnapshotContext();
        source = newSource(caseInsensitiveSchemaContaining(new TableId("testdb", null, "MyTable")));

        startSnapshotOf("otherdb\\..*", "testdb.MYTABLE");

        assertThat(context.getDataCollections())
                .extracting(DataCollection::getId)
                .containsExactly(new TableId("testdb", null, "MyTable"));
    }

    /**
     * A signal may name a data collection the database schema does not know about yet, e.g. a table created
     * just before the signal was sent through a channel other than the change stream. Looking that id up must
     * not make the table filter exclude the table: the filter caches its decisions, and the table is still to
     * be captured once its first change arrives.
     */
    @Test
    @FixFor("dbz#1563")
    public void shouldNotExcludeTableUnknownToSchemaFromCapture() throws Exception {
        final Tables.TableFilter tableFilter = schemaIncludeFilter("s1");
        pausedSnapshotContext(false);
        source = newSource(schemaFilteredBy(tableFilter, false), false);

        startSnapshotOf("s1.tab2");

        assertThat(tableFilter.isIncluded(new TableId(null, "s1", "tab2"))).isTrue();
    }

    /**
     * The ids of the start-snapshot signal that match no schema id are looked up as literal ids. On a connector
     * whose ids put the schema before the table, they must be parsed that way, too: the table filter decides by
     * the schema, and a table it excludes keeps the case it was spelled in, so the stop signal does not find it.
     */
    @Test
    @FixFor("dbz#1563")
    public void shouldStopSnapshotOfMixedCaseTableWhenSchemaPrecedesTable() throws Exception {
        final SignalBasedIncrementalSnapshotContext<TableId> context = pausedSnapshotContext(false);
        source = newSource(schemaFilteredBy(schemaIncludeFilter("s1"), true, new TableId(null, "s1", "MyTable")), false);

        startSnapshotOf("s1.MYTABLE");
        assertThat(context.snapshotRunning()).isTrue();

        source.requestStopSnapshot(null, offsetContext, Map.of(), List.of(".*"));
        source.readChunk(null, offsetContext);

        assertThat(context.snapshotRunning()).isFalse();
    }

    /**
     * With case-insensitive table ids, streamed events use the id of the table schema. The snapshot can have been
     * requested with another case, e.g. for a table the schema did not know when the signal arrived, or in an offset
     * stored by an earlier version. An event of the table must still remove its row from the window.
     */
    @Test
    @FixFor("debezium/dbz#125")
    public void shouldDeduplicateWindowForTableRequestedInOtherCaseWhenTableIdsAreCaseInsensitive() throws Exception {
        source = newSource(schemaFilteredBy(tableId -> true, true, new TableId("testdb", null, "MyTable"), new TableId("testdb", null, "Other")));
        openWindowOfSnapshotOf("testdb.mytable");
        final Struct key = keyOf(1);
        source.window.put(key, new Object[]{ 1 });

        source.processMessage(null, new TableId("testdb", null, "Other"), key, offsetContext);
        assertThat(source.window).containsKey(key);

        source.processMessage(null, new TableId("testdb", null, "MyTable"), key, offsetContext);
        assertThat(source.window).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#125")
    public void shouldDeduplicateWindowBeforeTableSchemaIsKnown() throws Exception {
        source = newSource(schemaFilteredBy(tableId -> true, true));
        openWindowOfSnapshotOf("testdb.mytable");
        final var key = keyOf(1);
        source.window.put(key, new Object[]{ 1 });

        source.processMessage(null, new TableId("Other", null, "MyTable"), key, offsetContext);
        assertThat(source.window).containsKey(key);

        source.processMessage(null, new TableId("TestDb", null, "MyTable"), key, offsetContext);
        assertThat(source.window).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @FixFor("debezium/dbz#125")
    public void shouldCompareSignalAndSnapshotDatabasesUsingTableIdCaseSensitivity(boolean caseInsensitive) {
        source = newSource(schemaFilteredBy(tableId -> true, caseInsensitive));
        try (var log = LogInterceptor.forClass(AbstractIncrementalSnapshotChangeEventSource.class)) {
            source.validateSignalTableConfiguration(List.of(new DataCollection<>(new TableId("Debezium", null, "products"))));
            assertThat(log.containsWarnMessage("is using signal table from database")).isEqualTo(!caseInsensitive);

            log.clear();
            source.validateSignalTableConfiguration(List.of(new DataCollection<>(new TableId("other", null, "products"))));
            assertThat(log.containsWarnMessage("is using signal table from database")).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @FixFor("debezium/dbz#125")
    public void shouldSelectSignalTableForPartitionUsingDatabaseCaseSensitivity(boolean caseInsensitive) throws SQLException {
        final var config = new TestRelationalDatabaseConfig(config(true).getConfig().edit()
                .with(RelationalDatabaseConnectorConfig.SIGNAL_DATA_COLLECTION, "other.signal,Inventory.signal")
                .build(), null, null, 0);
        final var partition = new AbstractPartition("inventory") {
            @Override
            public Map<String, String> getSourcePartition() {
                return Map.of("database", databaseName);
            }
        };
        try (var connection = new JdbcConnection(config.getJdbcConfig(), c -> null, "\"", "\"")) {
            source = new SignalBasedIncrementalSnapshotChangeEventSource<>(config, connection, null, schemaFilteredBy(id -> true, caseInsensitive),
                    null, progressListener, null, notificationService);
            assertThat(source.getSignalTableNameForPartition(partition)).isEqualTo(caseInsensitive ? "\"Inventory\".\"signal\"" : null);
        }
    }

    /**
     * With case-sensitive table ids, a table whose name differs only in case is another table, so its events do not
     * remove rows from the window.
     */
    @Test
    @FixFor("debezium/dbz#125")
    public void shouldNotDeduplicateWindowForTableInOtherCaseWhenTableIdsAreCaseSensitive() throws Exception {
        source = newSource(schemaFilteredBy(tableId -> true, false, new TableId("testdb", null, "MyTable"), new TableId("testdb", null, "mytable")));
        openWindowOfSnapshotOf("testdb.mytable");
        final Struct key = keyOf(1);
        source.window.put(key, new Object[]{ 1 });

        source.processMessage(null, new TableId("testdb", null, "MyTable"), key, offsetContext);
        assertThat(source.window).containsKey(key);

        source.processMessage(null, new TableId("testdb", null, "mytable"), key, offsetContext);
        assertThat(source.window).isEmpty();
    }

    /**
     * Puts a snapshot of the given data collection on {@link #offsetContext}, with the window of its first chunk open.
     */
    private void openWindowOfSnapshotOf(String dataCollectionId) {
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf(dataCollectionId);
        context.startNewChunk();
        assertThat(context.openWindow(context.currentChunkId())).isTrue();
    }

    private static Struct keyOf(int id) {
        final Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        return new Struct(keySchema).put("id", id);
    }

    /**
     * Puts an empty, paused snapshot context on {@link #offsetContext}. Being paused keeps the source from
     * doing anything beyond processing the signals it is sent, so that the outcome of a test is the one of
     * those signals alone.
     */
    private SignalBasedIncrementalSnapshotContext<TableId> pausedSnapshotContext() {
        return pausedSnapshotContext(true);
    }

    private SignalBasedIncrementalSnapshotContext<TableId> pausedSnapshotContext(boolean useCatalogBeforeSchema) {
        final SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>(useCatalogBeforeSchema);
        context.pauseSnapshot();
        doReturn(context).when(offsetContext).getIncrementalSnapshotContext();
        return context;
    }

    private void startSnapshotOf(String... dataCollectionIds) throws InterruptedException {
        source.addDataCollectionNamesToSnapshot(
                new SignalPayload<>(null, "signal-1", "execute-snapshot", null, offsetContext, Map.of()),
                SnapshotConfiguration.Builder.builder().dataCollections(List.of(dataCollectionIds)).surrogateKey("").build());
    }

    private RelationalDatabaseSchema caseInsensitiveSchemaContaining(TableId... tableIds) {
        return schemaFilteredBy(tableId -> true, true, tableIds);
    }

    /**
     * A schema that holds the given tables and includes the ones the given filter includes.
     */
    private RelationalDatabaseSchema schemaFilteredBy(Tables.TableFilter tableFilter, boolean tableIdCaseInsensitive, TableId... tableIds) {
        return new RelationalDatabaseSchema(config(true), null, tableFilter, null, null, tableIdCaseInsensitive, null, null) {
            {
                for (TableId tableId : tableIds) {
                    tables().overwriteTable(Table.editor().tableId(tableId).create());
                }
            }

            @Override
            public boolean tableInformationComplete() {
                return false;
            }
        };
    }

    /**
     * The table filter of a connector whose table ids put the schema before the table, capturing the given schemas.
     */
    private Tables.TableFilter schemaIncludeFilter(String schemaIncludeList) {
        return new RelationalTableFilters(
                Configuration.create().with(RelationalDatabaseConnectorConfig.SCHEMA_INCLUDE_LIST, schemaIncludeList).build(),
                tableId -> true, TableId::toString, false)
                .dataCollectionFilter();
    }

    private RelationalDatabaseConnectorConfig config(boolean useCatalogBeforeSchema) {
        final Configuration configuration = Configuration.create()
                .with(RelationalDatabaseConnectorConfig.SIGNAL_DATA_COLLECTION, "debezium.signal")
                .with(RelationalDatabaseConnectorConfig.TOPIC_PREFIX, "core")
                .build();
        return new RelationalDatabaseConnectorConfig(configuration, null, null, 0, ColumnFilterMode.CATALOG, useCatalogBeforeSchema) {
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

    /**
     * A failure before the window has even been opened leaves the connection with an aborted transaction
     * on a source that does not auto-commit; without a rollback every subsequent statement on that
     * connection fails with "current transaction is aborted".
     */
    @Test
    @FixFor("debezium/dbz#3197")
    public void shouldRollbackWhenReadChunkFailsBeforeWindowOpen() throws Exception {
        final SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> source = rollbackRequiredSource();
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf("public.a");

        when(jdbcConnection.commit()).thenThrow(new SQLException("transaction aborted"));

        source.readChunk(null, offsetContext);

        verify(jdbcConnection).rollback();
        // The round still advances past the table rather than retrying it forever.
        assertThat(context.getDataCollections()).isEmpty();
    }

    /**
     * Connectors other than PostgreSQL keep the transaction usable after a failed statement, and DB2
     * streams changes through the same connection; rolling back would close its streaming result set and
     * stop the connector.
     */
    @Test
    @FixFor("debezium/dbz#3197")
    public void shouldNotRollbackWhenConnectorKeepsTransactionUsable() throws Exception {
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf("public.a");

        when(jdbcConnection.commit()).thenThrow(new SQLException("transaction failed"));

        source.readChunk(null, offsetContext);

        verify(jdbcConnection, never()).rollback();
        assertThat(context.getDataCollections()).isEmpty();
    }

    /**
     * The sequence of the issue: the chunk query of the last data collection fails, the inner catch skips
     * to the next one and finds none, so {@code currentDataCollectionId()} is {@code null} by the time
     * {@code emitWindowClose} fails and the outer catch formats its message with that id.
     */
    @Test
    @FixFor("debezium/dbz#3197")
    public void shouldNotThrowNPEWhenLastDataCollectionFails() throws Exception {
        final ChunkReadingSource source = chunkReadingSource();
        source.failWindowClose = true;
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf("public.a");

        when(chunkStatement.executeQuery()).thenThrow(new SQLException("chunk query failed"));

        source.readChunk(null, offsetContext);

        assertThat(context.getDataCollections()).isEmpty();
    }

    /**
     * A chunk query that succeeds but returns a column the in-memory schema does not know yet (a table
     * altered mid-round) makes {@code ColumnUtils.toArray} throw {@link IllegalArgumentException}, which
     * leaves through the generic outer catch. The rows read so far must not survive into the next table's
     * window, and the window must still be closed or a read-only source never takes its high watermark.
     */
    @Test
    @FixFor("debezium/dbz#3197")
    public void shouldClearWindowAndCloseItOnNonSqlFailure() throws Exception {
        final ChunkReadingSource source = chunkReadingSource();
        // Two collections so that the snapshot is still running after the first one is abandoned, which is
        // the case in which an unclosed window would stall the round.
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf("public.a", "public.b");

        seedWindowWithOneRow(source);
        when(chunkResultSetMetaData.getColumnName(1)).thenReturn("added_column");

        source.readChunk(null, offsetContext);

        // The partially read rows must not be emitted under the next table's id.
        assertThat(source.window).isEmpty();
        assertThat(source.windowCloseCount).isEqualTo(1);
        // The failed collection is skipped, the round continues with the next one.
        assertThat(context.getDataCollections()).extracting(DataCollection::getId)
                .containsExactly(new TableId("public", null, "b"));
        // A non-SQL failure does not abort a transaction. Rolling back would close the streaming result
        // set of connectors that share this connection (DB2) and stop the connector.
        verify(jdbcConnection, never()).rollback();
    }

    /**
     * A stop signal processed while the chunk was being read leaves {@code readChunk} through the early
     * return that deliberately emits no window close. Recovering an unclosed window must not turn that
     * into an extra close, which for a signal-based connector is a spurious row in the signal table.
     */
    @Test
    @FixFor("debezium/dbz#3197")
    public void shouldNotCloseWindowWhenSnapshotIsStoppedWhileReadingChunk() throws Exception {
        final ChunkReadingSource source = chunkReadingSource();
        final SignalBasedIncrementalSnapshotContext<TableId> context = snapshotInProgressOf("public.a");

        // The chunk query returns no rows, and the snapshot is stopped while it is being read, exactly as a
        // stop signal processed on another thread would.
        when(chunkResultSet.next()).thenReturn(false);
        doAnswer(invocation -> {
            context.nextDataCollection();
            return null;
        }).when(progressListener).currentChunk(any(), any(), any(), any(), any());

        source.readChunk(null, offsetContext);

        assertThat(context.snapshotRunning()).isFalse();
        assertThat(source.windowCloseCount).isZero();
    }

    /**
     * Puts one row in the window before {@code ColumnUtils.toArray} is reached, so that abandoning the
     * table has something to leak.
     */
    private void seedWindowWithOneRow(ChunkReadingSource source) {
        source.window.put(new Struct(SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build()), new Object[]{ 1 });
    }

    /**
     * A source wired up far enough for {@code readChunk} to actually run a chunk query: the table is known
     * to the schema and has a key, the maximum key is already resolved and the chunk query returns
     * {@link #chunkStatement}'s result set, whose single column is named by {@link #chunkResultSetMetaData}.
     */
    @SuppressWarnings("unchecked")
    private ChunkReadingSource chunkReadingSource() throws Exception {
        final Column idColumn = Column.editor().name("id").jdbcType(Types.INTEGER).create();
        final Table table = Table.editor().tableId(CHUNK_TABLE_ID).addColumn(idColumn).setPrimaryKeyNames("id").create();

        final ChunkQueryBuilder<TableId> chunkQueryBuilder = mock(ChunkQueryBuilder.class);
        when(chunkQueryBuilder.prepareTable(any(), any())).thenReturn(table);
        when(chunkQueryBuilder.getQueryColumns(any(), any())).thenReturn(List.of(idColumn));
        when(chunkQueryBuilder.buildMaxPrimaryKeyQuery(any(), any(), any())).thenReturn("SELECT MAX(id) FROM a");
        when(chunkQueryBuilder.buildChunkQuery(any(), any(), any())).thenReturn("SELECT id FROM a");
        lenient().when(chunkQueryBuilder.estimateRowCount(any(), any())).thenReturn(OptionalLong.of(1));

        // Only read by the tests that get as far as reading the result set, hence lenient.
        chunkResultSetMetaData = mock(ResultSetMetaData.class);
        lenient().when(chunkResultSetMetaData.getColumnCount()).thenReturn(1);
        lenient().when(chunkResultSetMetaData.getColumnName(1)).thenReturn("id");

        chunkResultSet = mock(ResultSet.class);
        lenient().when(chunkResultSet.getMetaData()).thenReturn(chunkResultSetMetaData);

        chunkStatement = mock(PreparedStatement.class);
        lenient().when(chunkStatement.executeQuery()).thenReturn(chunkResultSet);
        when(chunkQueryBuilder.readTableChunkStatement(any(), any(), any())).thenReturn(chunkStatement);

        final RelationalDatabaseSchema databaseSchema = mock(RelationalDatabaseSchema.class);
        when(databaseSchema.tableFor(CHUNK_TABLE_ID)).thenReturn(table);
        lenient().when(databaseSchema.schemaFor(CHUNK_TABLE_ID)).thenReturn(mock(TableSchema.class));

        // The builder is read in the constructor, so it has to be stubbed before the source is built.
        doReturn(chunkQueryBuilder).when(jdbcConnection).chunkQueryBuilder(any());
        // The maximum key is resolved before the chunk query and must succeed for it to be reached.
        when(jdbcConnection.queryAndMap(any(), any())).thenReturn(new Object[]{ Integer.MAX_VALUE });

        return new ChunkReadingSource(config(true), jdbcConnection, databaseSchema, progressListener, notificationService);
    }

    /**
     * Test-visible subclass that counts {@code emitWindowClose} calls and can be made to fail it. The base
     * signal-based implementation only logs a warning when there is no signal table, so counting the calls
     * is the only way to observe that the window was closed.
     */
    private static class ChunkReadingSource extends SignalBasedIncrementalSnapshotChangeEventSource<TestPartition, TableId> {

        int windowCloseCount = 0;
        boolean failWindowClose = false;

        ChunkReadingSource(RelationalDatabaseConnectorConfig connectorConfig,
                           JdbcConnection jdbcConnection,
                           RelationalDatabaseSchema databaseSchema,
                           SnapshotProgressListener<TestPartition> progressListener,
                           NotificationService<TestPartition, OffsetContext> notificationService) {
            super(connectorConfig, jdbcConnection, null, databaseSchema, Clock.SYSTEM, progressListener, null, notificationService);
        }

        @Override
        protected void emitWindowClose(TestPartition partition, OffsetContext offsetContext) throws Exception {
            windowCloseCount++;
            if (failWindowClose) {
                throw new SQLException("cannot emit window close");
            }
            super.emitWindowClose(partition, offsetContext);
        }
    }
}
