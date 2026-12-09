/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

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
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(null, null).isNull()).isTrue();
    }

    @Test
    public void shouldUseProcessedPositionWithoutCommits() {
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), Scn.NULL))
                .isEqualTo(Scn.valueOf(200));
        assertThat(BufferedLogMinerStreamingChangeEventSource.resolveBlockingSnapshotScn(Scn.valueOf(200), null))
                .isEqualTo(Scn.valueOf(200));
    }
}
