/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.BitSet;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

/**
 * Unit tests of {@link UnsupportedUndoRows}.
 */
public class UnsupportedUndoRowsTest {

    @Test
    @FixFor("debezium/dbz#3359")
    void hashShouldIdentifyThePositions() {
        assertThat(hash()).isNull();
        assertThat(hash(3)).isNotEqualTo(hash(35));
        assertThat(hash(3, 35)).isNotEqualTo(hash(4, 36));
        assertThat(hash(3)).isNotEqualTo(hash(3, 35));
        assertThat(IntStream.range(0, 100_000).mapToObj(UnsupportedUndoRowsTest::hash).distinct()).hasSize(100_000);
    }

    @Test
    @FixFor("debezium/dbz#3359")
    void hashShouldNotChangeAsItIsKeptInOffsets() {
        assertThat(hash(3)).isEqualTo(-537132696929009172L);
        assertThat(hash(3, 35)).isEqualTo(8190503032834270760L);
    }

    private static Long hash(int... positions) {
        final BitSet bits = new BitSet();
        IntStream.of(positions).forEach(bits::set);
        return UnsupportedUndoRows.hash(bits);
    }
}
