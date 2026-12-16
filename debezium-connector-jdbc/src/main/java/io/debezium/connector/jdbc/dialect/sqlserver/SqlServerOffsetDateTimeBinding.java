/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.sqlserver;

import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Creates bind values for SQL Server {@code datetimeoffset} columns.
 * <p>
 * The SQL Server JDBC driver binds an {@link OffsetDateTime} before the start of the Gregorian
 * calendar using the hybrid Julian/Gregorian calendar, which shifts the value by days; for example
 * {@code 0001-01-01} is stored as {@code 0001-01-03}. Such values are bound as text instead, so that
 * SQL Server performs the conversion.
 */
final class SqlServerOffsetDateTimeBinding {

    private static final int FIRST_GREGORIAN_YEAR = 1583;

    // The maximum fractional precision of datetimeoffset is 7 digits
    private static final DateTimeFormatter TEXT_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSSSxxx");

    private SqlServerOffsetDateTimeBinding() {
    }

    static ValueBindDescriptor bind(int index, OffsetDateTime value, int jdbcType) {
        if (value.getYear() < FIRST_GREGORIAN_YEAR) {
            // Offsets of historic local mean time have seconds, which the text format and the
            // datetimeoffset type cannot represent, so express the same instant in UTC
            final OffsetDateTime text = value.getOffset().getTotalSeconds() % 60 == 0 ? value : value.withOffsetSameInstant(ZoneOffset.UTC);
            return new ValueBindDescriptor(index, text.format(TEXT_FORMATTER), Types.VARCHAR);
        }
        return new ValueBindDescriptor(index, value, jdbcType);
    }
}
