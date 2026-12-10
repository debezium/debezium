/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAdjuster;
import java.util.Locale;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * String representation for Oracle timestamps that cannot be safely represented as epoch nanoseconds.
 * <p>
 * Values are encoded as ISO-8601 local date-times with exactly nine fractional second digits, such as
 * {@code 2018-03-27T12:34:56.125456789}. The type intentionally belongs to the Oracle connector because
 * its string form avoids the epoch range limitation of the shared Debezium timestamp types.
 */
public final class TimestampString {

    public static final String SCHEMA_NAME = "io.debezium.connector.oracle.TimestampString";

    private static final DateTimeFormatter FORMATTER = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ISO_LOCAL_DATE)
            .appendLiteral('T')
            .appendPattern("HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 9, 9, true)
            .toFormatter(Locale.ROOT);

    public static SchemaBuilder builder() {
        return SchemaBuilder.string()
                .name(SCHEMA_NAME)
                .version(1);
    }

    public static Schema schema() {
        return builder().build();
    }

    /**
     * Convert an Oracle local timestamp to an ISO-8601 string without applying an epoch conversion.
     *
     * @param value the local timestamp
     * @param adjuster optional temporal adjuster
     * @return the formatted timestamp
     */
    public static String toIsoString(LocalDateTime value, TemporalAdjuster adjuster) {
        LocalDateTime timestamp = value;
        if (adjuster != null) {
            timestamp = timestamp.with(adjuster);
        }
        return FORMATTER.format(timestamp);
    }

    private TimestampString() {
    }
}
