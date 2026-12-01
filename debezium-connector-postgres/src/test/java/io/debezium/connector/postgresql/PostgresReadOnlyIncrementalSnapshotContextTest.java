/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

public class PostgresReadOnlyIncrementalSnapshotContextTest {

    private PostgresReadOnlyIncrementalSnapshotContext<Object> context;

    @BeforeEach
    void setUp() {
        context = new PostgresReadOnlyIncrementalSnapshotContext<>();
    }

    private void setWatermarks(final PgSnapshot low, final PgSnapshot high) {
        context.setLowWatermark(low);
        context.setHighWatermark(high);
    }

    @Test
    void nullHighWatermarkReturnsFalse() {
        assertThat(context.isPastHighWatermark(100L)).isFalse();
    }

    @Test
    void nullEventTxIdReturnsFalse() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(null)).isFalse();
    }

    @Test
    void eventTxIdBelowXMinReturnsFalse() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(790L)).isFalse();
    }

    @Test
    void eventTxIdBetweenXMinAndXMaxReturnsFalse() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(800L)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3147")
    void eventTxIdExactlyAtXMaxReturnsTrue() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(802L)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3147")
    void eventTxIdAboveXMaxReturnsTrue() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(805L)).isTrue();
    }

    @Test
    void lowWatermarkXMaxGreaterThanHighWatermarkXMaxUsesLowWatermark() {
        // A watermark pair this way round is unusual but possible, so the bound is the higher of the two.
        setWatermarks(
                new PgSnapshot(795L, 810L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.isPastHighWatermark(809L)).isFalse();
        assertThat(context.isPastHighWatermark(810L)).isTrue();
        assertThat(context.isPastHighWatermark(811L)).isTrue();
    }

    @Test
    void watermarksChangedWithNullPreviousDoesNotThrow() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.watermarksChanged()).isTrue();
    }

    @Test
    void watermarksChangedReturnsFalseWhenUnchanged() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));
        // Closing the window is what moves the current watermarks to the previous ones.
        context.closeWindow();
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));

        assertThat(context.watermarksChanged()).isFalse();
    }

    @Test
    void watermarksChangedReturnsTrueWhenChanged() {
        setWatermarks(
                new PgSnapshot(795L, 799L, Set.of()),
                new PgSnapshot(795L, 802L, Set.of()));
        context.closeWindow();
        setWatermarks(
                new PgSnapshot(800L, 805L, Set.of()),
                new PgSnapshot(800L, 810L, Set.of()));

        assertThat(context.watermarksChanged()).isTrue();
    }
}
