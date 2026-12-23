/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.CommitScn;
import io.debezium.connector.oracle.Scn;

/**
 * Tests how the buffered LogMiner streaming source resolves the SCN that a blocking snapshot reads at.
 */
public class BlockingSnapshotScnTest {

    @Test
    public void shouldUseProcessedPositionWhenItIsAheadOfHighestCheckpoint() {
        assertThat(resolve(200, 100, 150, null)).isEqualTo(Scn.valueOf(200));
    }

    @Test
    public void shouldUseProcessedPositionWhenItEqualsHighestCheckpoint() {
        assertThat(resolve(150, 100, 150, null)).isEqualTo(Scn.valueOf(150));
    }

    @Test
    public void shouldUseProcessedPositionWithoutCheckpoints() {
        assertThat(resolve(200, 100, null, null)).isEqualTo(Scn.valueOf(200));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), Scn.valueOf(100), null, null))
                .isEqualTo(Scn.valueOf(200));
    }

    @Test
    public void shouldWaitWhileCatchingUpAfterRestart() {
        // After a restart streaming reads again from the offset SCN, and its processed position is
        // below commits it emitted before the restart.
        assertThat(resolve(120, 100, 150, null).isNull()).isTrue();
    }

    @Test
    public void shouldWaitForHighestCheckpointAcrossRedoThreads() {
        // Two redo threads after a restart: thread 1 last committed at 150, thread 2 at 100. Streaming
        // must reach 150, not just thread 2's 100, before the snapshot may read.
        final Scn maxCheckpointScn = CommitScn.valueOf("150:1:0a0b0c,100:2:0d0e0f").getMaxCheckpointScn();
        assertThat(maxCheckpointScn).isEqualTo(Scn.valueOf(150));

        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(120), Scn.valueOf(90), maxCheckpointScn, Scn.NULL).isNull())
                .isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(149), Scn.valueOf(90), maxCheckpointScn, Scn.NULL).isNull())
                .isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(150), Scn.valueOf(90), maxCheckpointScn, Scn.NULL))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(170), Scn.valueOf(90), maxCheckpointScn, Scn.NULL))
                .isEqualTo(Scn.valueOf(170));
    }

    @Test
    public void shouldWaitForInitialSnapshotScnWithoutCheckpoints() {
        // After an initial snapshot that captured in-progress transactions, streaming starts below the
        // initial snapshot SCN and skips the commits below it, so no checkpoint is recorded yet.
        assertThat(resolve(120, 90, null, 150).isNull()).isTrue();
        assertThat(resolve(149, 90, null, 150).isNull()).isTrue();
        assertThat(resolve(150, 90, null, 150)).isEqualTo(Scn.valueOf(150));
        assertThat(resolve(170, 90, null, 150)).isEqualTo(Scn.valueOf(170));
    }

    @Test
    public void shouldWaitForInitialSnapshotScnAboveHighestCheckpoint() {
        assertThat(resolve(140, 90, 100, 150).isNull()).isTrue();
        assertThat(resolve(150, 90, 100, 150)).isEqualTo(Scn.valueOf(150));
    }

    @Test
    public void shouldWaitForHighestCheckpointAboveInitialSnapshotScn() {
        assertThat(resolve(160, 90, 170, 150).isNull()).isTrue();
        assertThat(resolve(170, 90, 170, 150)).isEqualTo(Scn.valueOf(170));
    }

    @Test
    public void shouldUseOffsetScnBeforeFirstProcessedIteration() {
        // On a quiet database no iteration may return rows for some time after the start
        assertThat(resolve(null, 200, 150, null)).isEqualTo(Scn.valueOf(200));
        assertThat(resolve(null, 150, 150, 150)).isEqualTo(Scn.valueOf(150));
        assertThat(resolve(null, 200, null, null)).isEqualTo(Scn.valueOf(200));
    }

    @Test
    public void shouldWaitWhenOffsetScnIsBelowCatchUpScnBeforeFirstProcessedIteration() {
        // An in-progress transaction holds the offset SCN back below the highest checkpoint
        assertThat(resolve(null, 120, 150, null).isNull()).isTrue();
        // Streaming starts below the initial snapshot SCN to capture in-progress transactions
        assertThat(resolve(null, 120, null, 150).isNull()).isTrue();
    }

    @Test
    public void shouldWaitWithoutAnyPosition() {
        assertThat(resolve(null, null, 150, null).isNull()).isTrue();
        assertThat(resolve(null, null, null, null).isNull()).isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(null, null, null, null).isNull()).isTrue();
    }

    @Test
    public void shouldUseHigherOfHighestCheckpointAndInitialSnapshotScnAsCatchUpScn() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.getBlockingSnapshotCatchUpScn(Scn.valueOf(150), Scn.valueOf(100)))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.getBlockingSnapshotCatchUpScn(Scn.valueOf(100), Scn.valueOf(150)))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.getBlockingSnapshotCatchUpScn(Scn.NULL, Scn.valueOf(150)))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.getBlockingSnapshotCatchUpScn(Scn.valueOf(150), null))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.getBlockingSnapshotCatchUpScn(null, Scn.NULL).isNull()).isTrue();
    }

    private static Scn resolve(Integer processedUpToScn, Integer offsetScn, Integer maxCheckpointScn, Integer initialSnapshotScn) {
        return BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(scn(processedUpToScn), scn(offsetScn), scn(maxCheckpointScn),
                scn(initialSnapshotScn));
    }

    private static Scn scn(Integer value) {
        return value == null ? Scn.NULL : Scn.valueOf(value);
    }
}
