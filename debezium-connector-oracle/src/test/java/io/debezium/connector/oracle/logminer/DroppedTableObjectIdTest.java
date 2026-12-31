/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Unit tests for resolving the object id of a change of a dropped table.
 */
public class DroppedTableObjectIdTest {

    @Test
    public void shouldKeepObjectIdOfRow() {
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(73215L, "OBJ# 73215")).isEqualTo(73215L);
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(73215L, "OBJ# 1")).isEqualTo(73215L);
    }

    @Test
    public void shouldUseObjectIdFromNameWhenRowHasNoObjectId() {
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, "OBJ# 73215")).isEqualTo(73215L);
    }

    @Test
    public void shouldKeepZeroWhenNameHasNoObjectId() {
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, null)).isZero();
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, "BIN$AAAAAAAAAAAAAAAAAAAAAA==$0")).isZero();
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, "OBJ# ")).isZero();
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, "OBJ# abc")).isZero();
        assertThat(AbstractLogMinerStreamingChangeEventSource.getDroppedTableObjectId(0L, "OBJ# 0")).isZero();
    }
}
