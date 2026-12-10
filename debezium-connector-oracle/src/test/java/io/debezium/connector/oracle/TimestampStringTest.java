/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;

import org.apache.kafka.connect.data.Schema;
import org.junit.Test;

public class TimestampStringTest {

    @Test
    public void shouldFormatTimestampWithNineFractionalDigits() {
        assertThat(TimestampString.toIsoString(LocalDateTime.of(2018, 3, 27, 12, 34, 56, 125456789), null))
                .isEqualTo("2018-03-27T12:34:56.125456789");
    }

    @Test
    public void shouldFormatOracleTimestampLimitsWithoutEpochOverflow() {
        assertThat(TimestampString.toIsoString(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000), null))
                .isEqualTo("9999-12-31T23:59:59.999999000");
        assertThat(TimestampString.toIsoString(LocalDateTime.of(1, 1, 1, 0, 0, 0, 0), null))
                .isEqualTo("0001-01-01T00:00:00.000000000");
    }

    @Test
    public void shouldDefineConnectorScopedStringSchema() {
        Schema schema = TimestampString.schema();
        assertThat(schema.name()).isEqualTo(TimestampString.SCHEMA_NAME);
        assertThat(schema.type()).isEqualTo(Schema.Type.STRING);
    }
}
