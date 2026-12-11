/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.type.debezium;

import java.sql.Types;
import java.util.Collection;
import java.util.List;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;

import io.debezium.connector.jdbc.type.AbstractType;
import io.debezium.connector.jdbc.type.JdbcType;
import io.debezium.data.Decimal;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * An implementation of {@link JdbcType} for {@link Decimal} values.
 *
 * @author Bitthal Ladiwal
 */
public class DecimalType extends AbstractType {

    public static final DecimalType INSTANCE = new DecimalType();

    @Override
    public String[] getRegistrationKeys() {
        return new String[]{ Decimal.LOGICAL_NAME };
    }

    @Override
    public String getTypeName(Schema schema, boolean isKey) {
        // The data passed by Decimal data types does not provide adequate information to
        // resolve the precision and scale for the data type, so instead we're going to default to the
        // maximum double-based data types for the dialect, using DOUBLE.
        return getDialect().getJdbcTypeName(Types.DOUBLE);
    }

    @Override
    public List<ValueBindDescriptor> bind(int index, Schema schema, Object value) {
        return List.of(new ValueBindDescriptor(index, toDecimalValue(value)));
    }

    @Override
    public Object[] convertArray(Schema schema, Collection<?> values) {
        return values.stream().map(this::toDecimalValue).toArray();
    }

    private Object toDecimalValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Struct) {
            final SpecialValueDecimal decimal = Decimal.toLogical((Struct) value);
            return decimal.getDecimalValue().map(decimalValue -> (Object) decimalValue).orElseGet(decimal::toDouble);
        }

        throw new ConnectException(String.format("Unexpected %s value '%s' with type '%s'", getClass().getSimpleName(),
                value, value.getClass().getName()));
    }
}
