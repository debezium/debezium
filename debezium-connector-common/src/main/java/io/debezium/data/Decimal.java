/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.data;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Objects;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;

import io.debezium.schema.SchemaFactory;

/**
 * An arbitrary precision decimal value with variable scale that can also represent
 * special values - NaN and positive or negative infinity.
 *
 * @author Bitthal Ladiwal
 *
 */
public class Decimal {
    public static final String LOGICAL_NAME = "io.debezium.data.Decimal";
    public static final String VALUE_FIELD = "value";
    public static final String SCALE_FIELD = "scale";
    public static final String SPECIAL_FIELD = "special";
    public static final int SCHEMA_VERSION = 1;

    public static final String NAN = "NAN";
    public static final String POSITIVE_INFINITY = "POSITIVE_INFINITY";
    public static final String NEGATIVE_INFINITY = "NEGATIVE_INFINITY";

    /**
     * Returns a {@link SchemaBuilder} for a Decimal. You can use the resulting SchemaBuilder
     * to set additional schema settings such as required/optional, default value, and documentation.
     *
     * @return the schema builder
     */
    public static SchemaBuilder builder() {
        return SchemaFactory.get().datatypeDecimalSchema();
    }

    /**
     * Returns a Schema for a Decimal but with all other default Schema settings.
     *
     * @return the schema
     * @see #builder()
     */
    public static Schema schema() {
        return builder().build();
    }

    /**
     * Returns a Schema for an optional Decimal but with all other default Schema settings.
     *
     * @return the schema
     * @see #builder()
     */
    public static Schema optionalSchema() {
        return builder().optional().build();
    }

    /**
     * Converts a value from its logical format to its encoded format - a struct containing
     * either the scale of the number and a binary representation of the number, or the
     * special value marker.
     *
     * @param schema of the encoded value
     * @param value the decimal value
     *
     * @return the encoded value
     */
    public static Struct fromLogical(Schema schema, SpecialValueDecimal value) {
        Objects.requireNonNull(value, "value may not be null");

        Struct result = new Struct(schema);
        if (value.getDecimalValue().isPresent()) {
            BigDecimal decimalValue = value.getDecimalValue().get();
            result.put(VALUE_FIELD, decimalValue.unscaledValue().toByteArray());
            result.put(SCALE_FIELD, decimalValue.scale());
        }
        else {
            result.put(SPECIAL_FIELD, value.getSpecialValue().orElseThrow(() -> new ConnectException("Special value is not set")));
        }

        return result;
    }

    /**
     * Decodes the encoded value - see {@link #fromLogical(Schema, SpecialValueDecimal)} for encoding format
     *
     * @param value the encoded value
     * @return the decoded value
     */
    public static SpecialValueDecimal toLogical(final Struct value) {
        final String specialValue = value.getString(SPECIAL_FIELD);
        if (specialValue != null) {
            switch (specialValue) {
                case NAN:
                    return SpecialValueDecimal.NOT_A_NUMBER;
                case POSITIVE_INFINITY:
                    return SpecialValueDecimal.POSITIVE_INF;
                case NEGATIVE_INFINITY:
                    return SpecialValueDecimal.NEGATIVE_INF;
                default:
                    throw new ConnectException("Unknown special decimal value '" + specialValue + "'");
            }
        }

        final byte[] unscaledValue = value.getBytes(VALUE_FIELD);
        final Integer scale = value.getInt32(SCALE_FIELD);
        if (unscaledValue == null || scale == null) {
            throw new ConnectException("Decimal value is missing both the numeric value and the special value");
        }

        return new SpecialValueDecimal(new BigDecimal(new BigInteger(unscaledValue), scale));
    }
}
