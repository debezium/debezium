/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.notification.IncrementalSnapshotNotificationService.TableScanCompletionStatus;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.RetryExecutor;

public class TableSnapshotWorkerTest {

    private static final TableId TABLE_ID = new TableId(null, "s1", "a");

    private final Map<Struct, Object[]> buffer = new LinkedHashMap<>();
    private final TableSnapshotContext<TableId> context = new TableSnapshotContext<>(
            new DataCollection<>(TABLE_ID), new SignalBasedIncrementalSnapshotContext<>());
    private RelationalDatabaseSchema databaseSchema;
    private ChunkQueryBuilder<TableId> chunkQueryBuilder;
    private JdbcConnection connection;
    private TableSnapshotWorker<Partition, TableId> worker;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception {
        final Column idColumn = Column.editor().name("id").jdbcType(Types.INTEGER).create();
        final Table table = Table.editor().tableId(TABLE_ID).addColumn(idColumn).setPrimaryKeyNames("id").create();

        databaseSchema = mock(RelationalDatabaseSchema.class);
        when(databaseSchema.tableFor(TABLE_ID)).thenReturn(table);

        chunkQueryBuilder = mock(ChunkQueryBuilder.class);
        when(chunkQueryBuilder.prepareTable(any(), any())).thenReturn(table);
        when(chunkQueryBuilder.getQueryColumns(any(), any())).thenReturn(List.of(idColumn));
        when(chunkQueryBuilder.buildChunkQuery(any(), any(), any())).thenReturn("SELECT id FROM a");
        when(chunkQueryBuilder.readTableChunkStatement(any(), any(), any(), any())).thenThrow(new SQLException("chunk query failed"));

        connection = mock(JdbcConnection.class);

        context.maximumKey(new Object[]{ 100 });
        worker = new TableSnapshotWorker<>(context, null, databaseSchema, chunkQueryBuilder, buffer,
                new RetryExecutor(1, 1L, 1L, 1.0, Clock.SYSTEM));
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldGiveTheTableUpWhenAChunkFailsOnAUsableConnection() throws Exception {
        when(connection.isValid()).thenReturn(true);
        final Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        buffer.put(new Struct(keySchema).put("id", 1), new Object[]{ 1 });

        assertThat(worker.readOneChunk(connection)).isFalse();

        assertThat(worker.completionStatus()).isEqualTo(TableScanCompletionStatus.SQL_EXCEPTION);
        assertThat(buffer).isEmpty();
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldFailTheRoundWhenTheConnectionIsLost() throws Exception {
        when(connection.isValid()).thenReturn(false);

        assertThatThrownBy(() -> worker.readOneChunk(connection))
                .isInstanceOf(SQLException.class)
                .hasMessage("chunk query failed");
        assertThat(worker.completionStatus()).isEqualTo(TableScanCompletionStatus.SUCCEEDED);
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldResolveTheTableSchemaForEveryChunk() throws Exception {
        when(connection.isValid()).thenReturn(true);

        worker.readOneChunk(connection);
        worker.readOneChunk(connection);

        verify(databaseSchema, times(2)).tableFor(TABLE_ID);
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldGiveTheTableUpWhenItsSchemaIsNoLongerKnown() throws Exception {
        when(databaseSchema.tableFor(TABLE_ID)).thenReturn(null);

        assertThat(worker.readOneChunk(connection)).isFalse();

        assertThat(worker.completionStatus()).isEqualTo(TableScanCompletionStatus.UNKNOWN_SCHEMA);
    }
}
