/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.postgres;

import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.type.AbstractType;
import io.debezium.connector.jdbc.type.JdbcType;
import io.debezium.connector.jdbc.util.ByteArrayUtils;
import io.debezium.data.BitArray;
import io.debezium.data.BitString;
import io.debezium.data.Bits;
import io.debezium.sink.column.ColumnDescriptor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * An implementation of {@link JdbcType} for {@link Bits} types.
 *
 * @author Chris Cranford
 */
class BitType extends AbstractType {

    public static final BitType INSTANCE = new BitType();

    @Override
    public String[] getRegistrationKeys() {
        return new String[]{ Bits.LOGICAL_NAME, BitString.LOGICAL_NAME, BitArray.LOGICAL_NAME, "BIT", "VARBIT" };
    }

    @Override
    public String getQueryBinding(ColumnDescriptor column, Schema schema, Object value) {
        if (isBitOne(schema)) {
            final Optional<String> columnType = getSourceColumnType(schema);
            if (columnType.isPresent() && "BIT".equals(columnType.get())) {
                final Optional<String> columnSize = getSourceColumnSize(schema);
                if (columnSize.isPresent() && "1".equals(columnSize.get())) {
                    return "cast(? as bit)";
                }
            }
        }
        return "cast(? as bit varying)";
    }

    @Override
    public String getDefaultValueBinding(Schema schema, Object value) {
        // todo: add support for BIT/VARBIT/BIT VARYING(n) default values
        return null;
    }

    @Override
    public String getTypeName(Schema schema, boolean isKey) {
        if (isBitOne(schema)) {
            return "bit";
        }

        final int bitSize = Integer.parseInt(schema.parameters().get(Bits.LENGTH_FIELD));
        if (Integer.MAX_VALUE == bitSize) {
            // this is the only way to detect a varying bit field without type propagation
            return "bit varying";
        }

        final Optional<String> columnType = getSourceColumnType(schema);
        if (columnType.isPresent() && "VARBIT".equals(columnType.get())) {
            return String.format("bit varying(%d)", bitSize);
        }

        if (!Bits.LOGICAL_NAME.equals(schema.name()) && !"BIT".equals(columnType.orElse(null))) {
            // BitString and BitArray keep the actual length, which bit(n) rejects when it is shorter than n
            return String.format("bit varying(%d)", bitSize);
        }

        return String.format("bit(%d)", bitSize);
    }

    @Override
    public List<ValueBindDescriptor> bind(int index, Schema schema, Object value) {

        if (value == null) {
            return List.of(new ValueBindDescriptor(index, null));
        }

        if (isBitOne(schema) && (value instanceof Boolean)) {
            return List.of(new ValueBindDescriptor(index, ((boolean) value) ? '1' : '0'));
        }

        if (BitString.LOGICAL_NAME.equals(schema.name())) {
            return List.of(new ValueBindDescriptor(index, value));
        }

        if (BitArray.LOGICAL_NAME.equals(schema.name())) {
            final List<?> bits = (List<?>) value;
            final StringBuilder builder = new StringBuilder(bits.size());
            bits.forEach(bit -> builder.append(Boolean.TRUE.equals(bit) ? '1' : '0'));
            return List.of(new ValueBindDescriptor(index, builder.toString()));
        }

        final int length = Integer.parseInt(schema.parameters().get(Bits.LENGTH_FIELD));
        return List.of(new ValueBindDescriptor(index, toBitString(ByteArrayUtils.getByteArrayFromValue(value), length)));
    }

    private boolean isBitOne(Schema schema) {
        return Objects.isNull(schema.name());
    }

    private String toBitString(byte[] value, int length) {
        final BitSet bits = BitSet.valueOf(value);
        final int width = length == Integer.MAX_VALUE ? bits.length() : length;
        final StringBuilder builder = new StringBuilder(width);
        for (int i = width - 1; i >= 0; --i) {
            builder.append(bits.get(i) ? '1' : '0');
        }
        return builder.toString();
    }

}
