/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.TimeZone;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.Test;

import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.Column;

import oracle.sql.TIMESTAMP;

public class OracleValueConvertersTest {

    private static final byte[] TIMESTAMP_UPPER_BOUND = {
            (byte) 0xC7, (byte) 0xC7, 0x0C, 0x1F, 0x18,
            0x3C, 0x3C, 0x3B, (byte) 0x9A, (byte) 0xC6, 0x18
    };

    @Test
    public void shouldUseJdbcTimeZoneConversionWhenAvailable() throws SQLException {
        final OffsetDateTime timestamp = OffsetDateTime.parse("2018-03-27T01:34:56.007891-11:00");

        final ZonedDateTime result = OracleValueConverters.convertTimestampWithLocalTimeZone(timestamp, null, null);

        assertThat(result).isEqualTo(timestamp.withOffsetSameInstant(ZoneOffset.UTC).toZonedDateTime());
    }

    @Test
    public void shouldApplyDatabaseTimeZoneWhenRawTimestampWithLocalTimeZoneFallsBackToDriver() throws SQLException {
        final oracle.jdbc.OracleConnection connection = mock(oracle.jdbc.OracleConnection.class);
        final oracle.jdbc.internal.OracleConnection internalConnection = mock(oracle.jdbc.internal.OracleConnection.class);
        when(connection.physicalConnectionWithin()).thenReturn(internalConnection);
        when(internalConnection.getDatabaseTimeZone()).thenReturn("+08:00");
        when(internalConnection.getSessionTimeZone()).thenReturn("+08:00");

        final ZonedDateTime result = OracleValueConverters.convertTimestampWithLocalTimeZone(
                null, connection, TIMESTAMP_UPPER_BOUND);

        assertThat(result.toLocalDateTime()).isEqualTo(LocalDateTime.of(9999, 12, 31, 15, 59, 59, 999999000));
        assertThat(result.getOffset()).isEqualTo(ZoneOffset.UTC);
    }

    @Test
    public void shouldNotSwallowSqlExceptionFromRawTimestampWithLocalTimeZoneFallback() throws SQLException {
        final oracle.jdbc.OracleConnection connection = mock(oracle.jdbc.OracleConnection.class);
        final oracle.jdbc.internal.OracleConnection internalConnection = mock(oracle.jdbc.internal.OracleConnection.class);
        when(connection.physicalConnectionWithin()).thenReturn(internalConnection);
        when(internalConnection.getDatabaseTimeZone()).thenThrow(new SQLException("connection failed"));

        assertThatThrownBy(() -> OracleValueConverters.convertTimestampWithLocalTimeZone(
                null, connection, TIMESTAMP_UPPER_BOUND))
                .isInstanceOf(SQLException.class)
                .hasMessage("connection failed");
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

    @Test
    public void shouldDecodeTimestampUpperBoundWithoutJdbcLocalDateTimeConversion() {
        assertThat(OracleValueConverters.decodeTimestamp(TIMESTAMP_UPPER_BOUND))
                .isEqualTo(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000));
    }

    @Test
    public void shouldConvertRawTimestampToTimestampString() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(true);
        final Field field = timestampField(true, null);

        assertThat(converters.convertTimestampToString(column, field, new TIMESTAMP(TIMESTAMP_UPPER_BOUND)))
                .isEqualTo("9999-12-31T23:59:59.999999000");
    }

    @Test
    public void shouldConvertHexToRawTimestampToTimestampString() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(true);
        final Field field = timestampField(true, null);

        assertThat(converters.convertTimestampToString(
                column, field, "HEXTORAW('C7C70C1F183C3C3B9AC618')"))
                .isEqualTo("9999-12-31T23:59:59.999999000");
    }

    @Test
    public void shouldReturnNullForOptionalTimestampString() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(true);
        final Field field = timestampField(true, null);

        assertThat(converters.convertTimestampToString(column, field, null)).isNull();
    }

    @Test
    public void shouldUseFallbackForRequiredTimestampStringWithoutSchemaDefault() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(false);
        final Field field = timestampField(false, null);

        assertThat(converters.convertTimestampToString(column, field, null))
                .isEqualTo("1970-01-01T00:00:00.000000000");
    }

    @Test
    public void shouldUseSchemaDefaultForRequiredTimestampString() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(false);
        final Field field = timestampField(false, "2001-02-03T04:05:06.123456789");

        assertThat(converters.convertTimestampToString(column, field, null))
                .isEqualTo("2001-02-03T04:05:06.123456789");
    }

    @Test
    public void shouldMapZeroTimestampStringToFallback() {
        final OracleValueConverters converters = createConverters();
        final Column column = timestampColumn(true);
        final Field field = timestampField(true, null);

        assertThat(converters.convertTimestampToString(column, field, "0"))
                .isEqualTo("1970-01-01T00:00:00.000000000");
    }

    @Test
    public void shouldPreserveWallClockTimeForJavaSqlTimestamp() {
        final TimeZone originalTimeZone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));

            final OracleValueConverters converters = createConverters();
            final Column column = timestampColumn(true);
            final Field field = timestampField(true, null);

            assertThat(converters.convertTimestampToString(
                    column, field, java.sql.Timestamp.valueOf(LocalDateTime.of(2018, 3, 27, 12, 34, 56, 125456789))))
                    .isEqualTo("2018-03-27T12:34:56.125456789");
        }
        finally {
            TimeZone.setDefault(originalTimeZone);
        }
    }

    private static OracleValueConverters createConverters() {
        final OracleConnectorConfig config = mock(OracleConnectorConfig.class);
        final OracleConnection connection = mock(OracleConnection.class);
        when(config.getTemporalPrecisionMode()).thenReturn(TemporalPrecisionMode.ADAPTIVE);
        when(config.getUnavailableValuePlaceholder()).thenReturn(new byte[0]);
        return new OracleValueConverters(config, connection);
    }

    private static Column timestampColumn(boolean optional) {
        return Column.editor()
                .name("PREC_COL")
                .type("TIMESTAMP(9)")
                .jdbcType(java.sql.Types.TIMESTAMP)
                .length(9)
                .scale(9)
                .optional(optional)
                .create();
    }

    private static Field timestampField(boolean optional, String defaultValue) {
        SchemaBuilder builder = TimestampString.builder();
        if (optional) {
            builder = builder.optional();
        }
        if (defaultValue != null) {
            builder = builder.defaultValue(defaultValue);
        }
        final Schema schema = builder.build();
        return new Field("PREC_COL", 0, schema);
    }
}
