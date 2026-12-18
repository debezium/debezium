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
    public void shouldUseProcessedPositionWhenItIsAheadOfHighestCommit() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), Scn.valueOf(150)))
                .isEqualTo(Scn.valueOf(200));
    }

    @Test
    public void shouldUseProcessedPositionWhenItEqualsHighestCommit() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(150), Scn.valueOf(150)))
                .isEqualTo(Scn.valueOf(150));
    }

    @Test
    public void shouldWaitWhileCatchingUpAfterRestart() {
        // After a restart streaming reads again from the offset SCN, and its processed position is
        // below commits it emitted before the restart.
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(120), Scn.valueOf(150)).isNull())
                .isTrue();
    }

    @Test
    public void shouldWaitBeforeFirstIteration() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.NULL, Scn.valueOf(150)).isNull()).isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.NULL, Scn.NULL).isNull()).isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(null, (Scn) null).isNull()).isTrue();
    }

    @Test
    public void shouldWaitForHighestCommitAcrossRedoThreads() {
        // Two redo threads after a restart: thread 1 last committed at 150, thread 2 at 100. Streaming
        // must reach 150, not just thread 2's 100, before the snapshot may read.
        final CommitScn commitScn = CommitScn.valueOf("150:1:0a0b0c,100:2:0d0e0f");
        assertThat(commitScn.getMaxCheckpointScn()).isEqualTo(Scn.valueOf(150));

        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(120), commitScn).isNull()).isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(149), commitScn).isNull()).isTrue();
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(150), commitScn))
                .isEqualTo(Scn.valueOf(150));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(170), commitScn))
                .isEqualTo(Scn.valueOf(170));
    }

    @Test
    public void shouldUseProcessedPositionWithEmptyCommitScn() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), CommitScn.empty()))
                .isEqualTo(Scn.valueOf(200));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), (CommitScn) null))
                .isEqualTo(Scn.valueOf(200));
    }

    @Test
    public void shouldUseProcessedPositionWithoutCommits() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), Scn.NULL))
                .isEqualTo(Scn.valueOf(200));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), (Scn) null))
                .isEqualTo(Scn.valueOf(200));
    }
}
