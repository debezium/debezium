/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

import org.junit.Test;

import oracle.sql.TIMESTAMP;

public class OracleValueConvertersTest {

    @Test
    public void shouldUseJdbcTimeZoneConversionWhenAvailable() throws SQLException {
        final OffsetDateTime timestamp = OffsetDateTime.parse("2018-03-27T01:34:56.007891-11:00");

        final ZonedDateTime result = OracleValueConverters.convertTimestampWithLocalTimeZone(timestamp, null);

        assertThat(result).isEqualTo(timestamp.withOffsetSameInstant(ZoneOffset.UTC).toZonedDateTime());
    }

    @Test
    public void shouldDecodeTimestampWithLocalTimeZoneUpperBoundFromRawBytes() throws SQLException {
        assertRawTimestampFallback(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000));
    }

    @Test
    public void shouldDecodeTimestampWithLocalTimeZoneLowerBoundFromRawBytes() throws SQLException {
        assertRawTimestampFallback(LocalDateTime.of(1, 1, 1, 0, 0));
    }

    @Test
    public void shouldParseOracleTimestampWithZoneWithoutOffset() {
        assertThat(OracleValueConverters.parseTimestampWithZone(
                "9999-12-31 15:59:59.999999000 AD", ZoneOffset.UTC))
                .isEqualTo(ZonedDateTime.of(9999, 12, 31, 15, 59, 59, 999999000, ZoneOffset.UTC));
        assertThat(OracleValueConverters.parseTimestampWithZone(
                "0000-12-31 15:55:00.000000000 AD", ZoneOffset.UTC))
                .isEqualTo(ZonedDateTime.of(0, 12, 31, 15, 55, 0, 0, ZoneOffset.UTC));
    }

    @Test
    public void shouldParseOracleTimestampWithZoneWithOffsetAndEra() {
        assertThat(OracleValueConverters.parseTimestampWithZone(
                "2018-03-27 01:34:56.007891234 -11:00", ZoneOffset.UTC))
                .isEqualTo(ZonedDateTime.of(2018, 3, 27, 1, 34, 56, 7891234, ZoneOffset.ofHours(-11)));
        assertThat(OracleValueConverters.parseTimestampWithZone(
                "0001-01-01 00:00:00.000000000 BC", ZoneOffset.UTC))
                .isEqualTo(ZonedDateTime.of(0, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
    }

    private void assertRawTimestampFallback(LocalDateTime timestamp) throws SQLException {
        final byte[] rawTimestamp = TIMESTAMP.of(timestamp).getBytes();

        final ZonedDateTime result = OracleValueConverters.convertTimestampWithLocalTimeZone(null, rawTimestamp);

        assertThat(result.toLocalDateTime()).isEqualTo(timestamp);
        assertThat(result.getOffset()).isEqualTo(ZoneOffset.UTC);
    }
}
