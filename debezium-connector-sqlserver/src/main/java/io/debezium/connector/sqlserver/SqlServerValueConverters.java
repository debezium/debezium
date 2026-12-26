/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collections;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.SchemaBuilder;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.data.Json;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.vector.FloatVector;
import io.debezium.jdbc.JdbcValueConverters;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.Column;
import io.debezium.relational.ValueConverter;
import io.debezium.time.StructuredZonedTimestamp;
import io.debezium.time.ZonedTimestamp;

import microsoft.sql.DateTimeOffset;
import microsoft.sql.Vector;

/**
 * Conversion of SQL Server specific datatypes.
 *
 * @author Jiri Pechanec
 *
 */
public class SqlServerValueConverters extends JdbcValueConverters {

    /**
     * Marker value indicating an unavailable column value.
     */
    public static final Object UNAVAILABLE_VALUE = new Object();

    private final byte[] unavailableValuePlaceholderBinary;
    private final String unavailableValuePlaceholderString;

    /**
     * Create a new instance that always uses UTC for the default time zone when
     * converting values without timezone information to values that require
     * timezones.
     * <p>
     *
     * @param decimalMode
     *            how {@code DECIMAL} and {@code NUMERIC} values should be
     *            treated; may be null if
     *            {@link io.debezium.jdbc.JdbcValueConverters.DecimalMode#PRECISE}
     *            is to be used
     * @param temporalPrecisionMode
     *            date/time value will be represented either as Connect datatypes or Debezium specific datatypes
     */
    public SqlServerValueConverters(DecimalMode decimalMode, TemporalPrecisionMode temporalPrecisionMode,
                                    CommonConnectorConfig.BinaryHandlingMode binaryMode) {
        this(decimalMode, temporalPrecisionMode, binaryMode, null);
    }

    /**
     * Create a new instance that always uses UTC for the default time zone when
     * converting values without timezone information to values that require
     * timezones.
     *
     * @param decimalMode
     *            how {@code DECIMAL} and {@code NUMERIC} values should be
     *            treated; may be null if
     *            {@link io.debezium.jdbc.JdbcValueConverters.DecimalMode#PRECISE}
     *            is to be used
     * @param temporalPrecisionMode
     *            date/time value will be represented either as Connect datatypes or Debezium specific datatypes
     * @param binaryMode
     *            how binary columns should be represented
     * @param unavailableValuePlaceholder
     *            the placeholder value for unavailable column values; may be null
     */
    public SqlServerValueConverters(DecimalMode decimalMode, TemporalPrecisionMode temporalPrecisionMode,
                                    CommonConnectorConfig.BinaryHandlingMode binaryMode,
                                    byte[] unavailableValuePlaceholder) {
        super(decimalMode, temporalPrecisionMode, ZoneOffset.UTC, null, null, binaryMode);
        if (unavailableValuePlaceholder != null) {
            this.unavailableValuePlaceholderBinary = unavailableValuePlaceholder;
            this.unavailableValuePlaceholderString = new String(unavailableValuePlaceholder);
        }
        else {
            this.unavailableValuePlaceholderBinary = null;
            this.unavailableValuePlaceholderString = null;
        }
    }

    public byte[] getUnavailableValuePlaceholderBinary() {
        return unavailableValuePlaceholderBinary;
    }

    public String getUnavailableValuePlaceholderString() {
        return unavailableValuePlaceholderString;
    }

    @Override
    public SchemaBuilder schemaBuilder(Column column) {
        switch (column.jdbcType()) {
            // Numeric integers
            case Types.TINYINT:
                // values are an 8-bit unsigned integer value between 0 and 255, we thus need to store it in short int
                return SchemaBuilder.int16();

            // Floating point
            case microsoft.sql.Types.SMALLMONEY:
            case microsoft.sql.Types.MONEY:
                return SpecialValueDecimal.builder(decimalMode, column.length(), column.scale().get());
            case microsoft.sql.Types.DATETIMEOFFSET:
                if (temporalPrecisionMode == TemporalPrecisionMode.STRUCTURED) {
                    return StructuredZonedTimestamp.builder();
                }
                return ZonedTimestamp.builder();
            case microsoft.sql.Types.VECTOR:
                return FloatVector.builder();
            case microsoft.sql.Types.JSON:
                return Json.builder();
            default:
                return super.schemaBuilder(column);
        }
    }

    @Override
    public ValueConverter converter(Column column, Field fieldDefn) {
        switch (column.jdbcType()) {
            // Numeric integers
            case Types.TINYINT:
                // values are an 8-bit unsigned integer value between 0 and 255, we thus need to store it in short int
                return (data) -> convertSmallInt(column, fieldDefn, data);

            // Floating point
            case microsoft.sql.Types.SMALLMONEY:
            case microsoft.sql.Types.MONEY:
                return (data) -> convertDecimal(column, fieldDefn, data);
            case microsoft.sql.Types.DATETIMEOFFSET:
                return (data) -> convertTimestampWithZone(column, fieldDefn, data);
            case microsoft.sql.Types.VECTOR:
                return (data) -> convertVector(column, fieldDefn, data);
            case microsoft.sql.Types.JSON:
                return (data) -> convertString(column, fieldDefn, data);

            // TODO Geometry and geography supported since 6.5.0
            default:
                return super.converter(column, fieldDefn);
        }
    }

    /**
     * Time precision in SQL Server is defined in scale, the default one is 7
     */
    @Override
    protected int getTimePrecision(Column column) {
        return column.scale().get();
    }

    @Override
    protected Object convertString(Column column, Field fieldDefn, Object data) {
        if (data == UNAVAILABLE_VALUE) {
            return unavailableValuePlaceholderString;
        }
        return super.convertString(column, fieldDefn, data);
    }

    @Override
    protected Object convertBinary(Column column, Field fieldDefn, Object data, BinaryHandlingMode mode) {
        if (data == UNAVAILABLE_VALUE) {
            data = unavailableValuePlaceholderBinary;
        }
        return super.convertBinary(column, fieldDefn, data, mode);
    }

    protected Object convertTimestampWithZone(Column column, Field fieldDefn, Object data) {
        if (!(data instanceof DateTimeOffset)) {
            return super.convertTimestampWithZone(column, fieldDefn, data);
        }
        final DateTimeOffset dto = (DateTimeOffset) data;

        // Timestamp is provided in UTC time
        final Timestamp utc = dto.getTimestamp();
        final ZoneOffset offset = ZoneOffset.ofTotalSeconds(dto.getMinutesOffset() * 60);
        return super.convertTimestampWithZone(column, fieldDefn, LocalDateTime.ofEpochSecond(utc.getTime() / 1000, utc.getNanos(), offset).atOffset(offset));
    }

    protected Object convertVector(Column column, Field fieldDefn, Object data) {
        return convertValue(column, fieldDefn, data, Collections.emptyList(), (r) -> {
            if (data instanceof Vector vector) {
                final Object[] elements = vector.getData();
                final float[] values = new float[elements.length];
                for (int i = 0; i < elements.length; i++) {
                    values[i] = ((Number) elements[i]).floatValue();
                }
                r.deliver(FloatVector.fromLogical(fieldDefn.schema(), values));
            }
            else if (data instanceof String value) {
                r.deliver(FloatVector.fromLogical(fieldDefn.schema(), value));
            }
        });
    }

}
