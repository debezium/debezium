/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;

import org.junit.Test;

public class TimestampUtilsTest {

    @Test
    public void shouldParseLogMinerTimestampWithEra() {
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('0001-01-01 00:00:00.000000000 AD')"))
                .isEqualTo(LocalDateTime.of(1, 1, 1, 0, 0));
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('9999-12-31 23:59:59.999999000 AD')"))
                .isEqualTo(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000));
    }

    @Test
    public void shouldParseTimestampWithoutEra() {
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('0001-01-01 00:00:00.000000000')"))
                .isEqualTo(LocalDateTime.of(1, 1, 1, 0, 0));
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('2020-02-01 00:00:00.')"))
                .isEqualTo(LocalDateTime.of(2020, 2, 1, 0, 0));
    }

    @Test
    public void shouldMapBcEraToProlepticYearZero() {
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('0001-01-01 00:00:00.000000000 BC')"))
                .isEqualTo(LocalDateTime.of(0, 1, 1, 0, 0));
    }

    @Test
    public void shouldParseEraSuffixCaseInsensitively() {
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('2024-01-01 00:00:00.000000000 ad')"))
                .isEqualTo(LocalDateTime.of(2024, 1, 1, 0, 0));
        assertThat(TimestampUtils.convertTimestampStringNoZoneToLocalDateTime(
                "TO_TIMESTAMP('0001-01-01 00:00:00.000000000 bc')"))
                .isEqualTo(LocalDateTime.of(0, 1, 1, 0, 0));
    }

    @Test
    public void shouldKeepExistingTimestampFunctionWithExplicitFormat() {
        String value = "TO_TIMESTAMP('2018-03-27 12:34:56.125456789', 'YYYY-MM-DD HH24:MI:SS.FF9')";
        assertThat(TimestampUtils.toSqlCompliantFunctionCall(value)).isEqualTo(value);
    }
}
