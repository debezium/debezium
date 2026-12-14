/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.RetryExecutor;

public class ParallelIncrementalSnapshotCoordinatorTest {

    private static final TableId TABLE_A = new TableId(null, "s1", "a");
    private static final TableId TABLE_B = new TableId(null, "s1", "b");
    private static final TableId TABLE_C = new TableId(null, "s1", "c");

    private final SignalBasedIncrementalSnapshotContext<TableId> snapshotContext = new SignalBasedIncrementalSnapshotContext<>();
    private final RetryExecutor retryPolicy = new RetryExecutor(1, 1L, 1L, 1.0, Clock.SYSTEM);
    private final ParallelIncrementalSnapshotCoordinator<Partition, TableId> coordinator = new ParallelIncrementalSnapshotCoordinator<>(
            2, () -> mock(JdbcConnection.class), "test", 0L, retryPolicy);

    @AfterEach
    public void shutdown() {
        coordinator.shutdown();
    }

    private void snapshot(TableId... tables) throws SQLException {
        final List<DataCollection<TableId>> dataCollections = Stream.of(tables)
                .map(table -> new DataCollection<>(table))
                .collect(Collectors.toList());
        coordinator.initializeTables(dataCollections, this::worker);
    }

    private TableSnapshotWorker<Partition, TableId> worker(DataCollection<TableId> dataCollection, Map<Struct, Object[]> buffer) {
        return new TableSnapshotWorker<>(new TableSnapshotContext<>(dataCollection, snapshotContext), null, null, null, buffer, retryPolicy);
    }

    private static Struct key(int id) {
        final Schema schema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        return new Struct(schema).put("id", id);
    }

    @Test
    public void shouldActivateAtMostAsManyTablesAsThreads() throws Exception {
        snapshot(TABLE_A, TABLE_B, TABLE_C);

        assertThat(coordinator.getActiveWorkers()).containsOnlyKeys(TABLE_A, TABLE_B);

        coordinator.markTableComplete(TABLE_A);

        assertThat(coordinator.getActiveWorkers()).containsOnlyKeys(TABLE_B, TABLE_C);
    }

    @Test
    public void shouldExposeTheRestartPointOfEveryActiveTable() throws Exception {
        snapshot(TABLE_A, TABLE_B);
        final TableSnapshotContext<TableId> context = coordinator.getActiveWorkers().get(TABLE_A).getContext();
        context.maximumKey(new Object[]{ 9 });
        context.nextChunkPosition(new Object[]{ 8 });
        context.sendEvent(new Object[]{ 7 });

        final var state = coordinator.snapshotPerTableState();

        assertThat(state).containsOnlyKeys(TABLE_A, TABLE_B);
        assertThat(state.get(TABLE_A).chunkPosition()).containsExactly(7);
        assertThat(state.get(TABLE_A).maximumKey()).containsExactly(9);
        assertThat(state.get(TABLE_B).chunkPosition()).isNull();
        assertThat(state.get(TABLE_B).maximumKey()).isNull();
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldForgetTheCompletionOfATableThatIsStopped() throws Exception {
        // The table read its last chunk, then a stop signal removed it before the next round processed the
        // completion: a later snapshot of the same table must start from scratch and not be closed unread.
        snapshot(TABLE_A);
        coordinator.recordCompletedTables(List.of(TABLE_A));

        assertThat(coordinator.removeTable(TABLE_A)).isTrue();
        snapshot(TABLE_A);

        assertThat(coordinator.consumeCompletedTables()).isEmpty();
        assertThat(coordinator.getActiveWorkers()).containsOnlyKeys(TABLE_A);
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldReadAgainACompletedTableWhoseLastChunkIsDiscarded() throws Exception {
        snapshot(TABLE_A);
        final TableSnapshotContext<TableId> context = coordinator.getActiveWorkers().get(TABLE_A).getContext();
        context.sendEvent(new Object[]{ 5 });
        context.nextChunkPosition(new Object[]{ 10 });
        coordinator.getWindowBuffer(TABLE_A).put(key(10), new Object[]{ 10 });
        coordinator.recordCompletedTables(List.of(TABLE_A));

        assertThat(coordinator.rereadTable(TABLE_A)).isTrue();

        assertThat(coordinator.windowBufferFor(TABLE_A)).isEmpty();
        assertThat(context.chunkEndPosititon()).containsExactly(5);
        assertThat(coordinator.consumeCompletedTables()).isEmpty();
    }

    @Test
    public void shouldKeepTheCompletionWhenNoBufferedChunkIsDiscarded() throws Exception {
        snapshot(TABLE_A);
        coordinator.recordCompletedTables(List.of(TABLE_A));

        assertThat(coordinator.rereadTable(TABLE_A)).isTrue();

        assertThat(coordinator.consumeCompletedTables()).containsExactly(TABLE_A);
    }
}
