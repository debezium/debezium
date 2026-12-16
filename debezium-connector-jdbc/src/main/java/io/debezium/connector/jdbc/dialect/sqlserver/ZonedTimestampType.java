/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.sqlserver;

import java.time.ZonedDateTime;
import java.util.List;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.type.JdbcType;
import io.debezium.connector.jdbc.type.debezium.DebeziumZonedTimestampType;
import io.debezium.sink.column.ColumnDescriptor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;
import io.debezium.time.ZonedTimestamp;

/**
 * An implementation of {@link JdbcType} for {@link ZonedTimestamp} values for SQL Server.
 */
public class ZonedTimestampType extends DebeziumZonedTimestampType {

    public static final ZonedTimestampType INSTANCE = new ZonedTimestampType();

    @Override
    public String getQueryBinding(ColumnDescriptor column, Schema schema, Object value) {
        return "cast(? as datetimeoffset(7))";
    }

    @Override
    protected List<ValueBindDescriptor> infinityTimestampValue(int index, Object value) {
        final String bound = POSITIVE_INFINITY.equals(value) ? getDialect().getTimestampPositiveInfinityValue() : getDialect().getTimestampNegativeInfinityValue();
        final ZonedDateTime zdt = ZonedDateTime.parse(bound, ZonedTimestamp.FORMATTER);
        return List.of(SqlServerOffsetDateTimeBinding.bind(index, zdt.toOffsetDateTime(), getJdbcBindType()));
    }

    @Override
    protected List<ValueBindDescriptor> normalTimestampValue(int index, Object value) {
        final ZonedDateTime zdt = clampIfOutOfRange(ZonedDateTime.parse((String) value, ZonedTimestamp.FORMATTER)).withZoneSameInstant(getDatabaseTimeZone().toZoneId());
        return List.of(SqlServerOffsetDateTimeBinding.bind(index, zdt.toOffsetDateTime(), getJdbcBindType()));
    }
}
