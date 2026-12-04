/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.Scn;
import io.debezium.doc.FixFor;

/**
 * The recently processed transactions on their own: packed and unpacked ids, removal by SCN, the cap and
 * the open-addressing set under many additions and removals.
 *
 * @author Chris Cranford
 */
public class ProcessedTransactionsTest {

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldRememberPackedAndUnpackedTransactionIds() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        processed.add("0A000100AA000000", Scn.valueOf(100));
        processed.add("0a000200bb000000", Scn.valueOf(101));
        processed.add("not-a-hex-id", Scn.valueOf(102));
        processed.add("0A000300", Scn.valueOf(103));

        assertThat(processed.size()).isEqualTo(4);
        assertThat(processed.contains("0A000100AA000000")).isTrue();
        // Hexadecimal digits are matched regardless of their case
        assertThat(processed.contains("0a000100aa000000")).isTrue();
        assertThat(processed.contains("0A000200BB000000")).isTrue();
        assertThat(processed.contains("not-a-hex-id")).isTrue();
        assertThat(processed.contains("0A000300")).isTrue();
        assertThat(processed.contains("0A000400CC000000")).isFalse();
        assertThat(processed.contains("other")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepTheFirstPlaceOfATransactionAddedAgain() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        processed.add("0A000100AA000000", Scn.valueOf(100));
        processed.add("0A000200BB000000", Scn.valueOf(101));
        processed.add("0A000100AA000000", Scn.valueOf(150));

        assertThat(processed.size()).isEqualTo(2);
        processed.removeBefore(Scn.valueOf(101));
        assertThat(processed.contains("0A000100AA000000")).isFalse();
        assertThat(processed.contains("0A000200BB000000")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldRemoveTransactionsThatEndedBeforeTheScn() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        processed.add("0A000100AA000000", Scn.valueOf(100));
        processed.add("unpacked-1", Scn.valueOf(110));
        processed.add("0A000300CC000000", Scn.valueOf(120));

        processed.removeBefore(Scn.valueOf(110));
        assertThat(processed.size()).isEqualTo(2);
        assertThat(processed.contains("0A000100AA000000")).isFalse();
        assertThat(processed.contains("unpacked-1")).isTrue();

        processed.removeBefore(Scn.valueOf(121));
        assertThat(processed.size()).isZero();
        assertThat(processed.contains("unpacked-1")).isFalse();
        assertThat(processed.contains("0A000300CC000000")).isFalse();

        // The anchor is set again by the next transaction, here far below the previous one
        processed.add("0A000400DD000000", Scn.valueOf(5));
        processed.removeBefore(Scn.valueOf(5));
        assertThat(processed.contains("0A000400DD000000")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepScnsBeyondTheLongRange() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        processed.add("0A000100AA000000", Scn.valueOf("18446744073709551000"));
        processed.add("0A000200BB000000", Scn.valueOf("18446744073709551615"));

        processed.removeBefore(Scn.valueOf("18446744073709551001"));
        assertThat(processed.contains("0A000100AA000000")).isFalse();
        assertThat(processed.contains("0A000200BB000000")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldForgetTheOldestWhenTheCapIsReached() {
        final ProcessedTransactions processed = new ProcessedTransactions(2);
        processed.add("0A000100AA000000", Scn.valueOf(100));
        processed.add("unpacked-1", Scn.valueOf(101));
        processed.add("0A000300CC000000", Scn.valueOf(102));

        assertThat(processed.size()).isEqualTo(2);
        assertThat(processed.contains("0A000100AA000000")).isFalse();
        assertThat(processed.contains("unpacked-1")).isTrue();
        assertThat(processed.contains("0A000300CC000000")).isTrue();

        processed.add("0A000400DD000000", Scn.valueOf(103));
        assertThat(processed.contains("unpacked-1")).isFalse();
        assertThat(processed.contains("0A000400DD000000")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldRememberEveryTransactionWithoutACap() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        for (int i = 0; i < 10_000; i++) {
            processed.add(transactionId(i), Scn.valueOf(i));
        }

        assertThat(processed.size()).isEqualTo(10_000);
        for (int i = 0; i < 10_000; i++) {
            assertThat(processed.contains(transactionId(i))).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldFindTheRemainingIdsAfterRemovals() {
        // Many removals from a growing set exercise the shifting of the keys that collide in a run
        final ProcessedTransactions processed = new ProcessedTransactions(1_000);
        for (int i = 0; i < 20_000; i++) {
            processed.add(transactionId(i), Scn.valueOf(i));
            if (i % 7 == 0) {
                processed.removeBefore(Scn.valueOf(i - 500));
            }
        }

        assertThat(processed.size()).isLessThanOrEqualTo(1_000);
        for (int i = 0; i < 20_000; i++) {
            assertThat(processed.contains(transactionId(i))).isEqualTo(i >= 20_000 - processed.size());
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldShrinkOnceMostTransactionsAreRemoved() {
        // A long-running transaction held the read position back while many others were processed
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        for (int i = 0; i < 100_000; i++) {
            processed.add(transactionId(i), Scn.valueOf(i));
        }
        final int queueCapacity = processed.queueCapacity();
        final int setCapacity = processed.setCapacity();

        processed.removeBefore(Scn.valueOf(100_000 - 10));
        assertThat(processed.size()).isEqualTo(10);
        assertThat(processed.queueCapacity()).isLessThan(queueCapacity).isLessThanOrEqualTo(64);
        assertThat(processed.setCapacity()).isLessThan(setCapacity).isLessThanOrEqualTo(128);
        for (int i = 0; i < 100_000; i++) {
            assertThat(processed.contains(transactionId(i))).isEqualTo(i >= 100_000 - 10);
        }

        // The remaining transactions keep their order, and the set and queue grow again
        for (int i = 100_000; i < 101_000; i++) {
            processed.add(transactionId(i), Scn.valueOf(i));
        }
        processed.removeBefore(Scn.valueOf(100_000));
        assertThat(processed.size()).isEqualTo(1_000);
        for (int i = 99_990; i < 101_000; i++) {
            assertThat(processed.contains(transactionId(i))).isEqualTo(i >= 100_000);
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldForgetEverythingWhenCleared() {
        final ProcessedTransactions processed = new ProcessedTransactions(0);
        processed.add("0A000100AA000000", Scn.valueOf(100));
        processed.add("unpacked-1", Scn.valueOf(101));

        processed.clear();
        assertThat(processed.size()).isZero();
        assertThat(processed.contains("0A000100AA000000")).isFalse();
        assertThat(processed.contains("unpacked-1")).isFalse();

        processed.add("0A000200BB000000", Scn.valueOf(102));
        assertThat(processed.contains("0A000200BB000000")).isTrue();
    }

    private static String transactionId(int number) {
        return String.format("%016X", 0x0A00010000000000L + number * 0x1_0001L);
    }
}
