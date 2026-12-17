/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import java.nio.ByteBuffer;
import java.sql.Types;
import java.util.List;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.type.AbstractBytesType;
import io.debezium.connector.jdbc.type.JdbcType;
import io.debezium.connector.jdbc.util.ByteArrayUtils;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * An implementation of {@link JdbcType} for Oracle {@code RAW} columns.
 *
 * Kafka Connect has only one type for binary data ({@code BYTES}), which {@link BytesType} writes as {@code BLOB}.
 * When the source connector sends the column type ({@code column.propagate.source.type} or
 * {@code datatype.propagate.source.type}), a {@code RAW} column is bound as {@code RAW}. This is required when the
 * column is part of the primary key: a {@code BLOB} cannot be compared in the {@code MERGE} of the upsert mode
 * (ORA-22848).
 */
class RawType extends AbstractBytesType {

    public static final RawType INSTANCE = new RawType();

    /**
     * The largest {@code RAW} column size (with {@code MAX_STRING_SIZE=EXTENDED}).
     */
    private static final int MAX_RAW_SIZE = 32767;

    @Override
    public String[] getRegistrationKeys() {
        return new String[]{ "RAW" };
    }

    @Override
    public String getTypeName(Schema schema, boolean isKey) {
        final int size = getSourceColumnSize(schema).map(Integer::parseInt).orElse(0);
        if (size > 0 && size <= MAX_RAW_SIZE) {
            return "raw(" + size + ")";
        }
        return "raw(2000)";
    }

    @Override
    public String getDefaultValueBinding(Schema schema, Object value) {
        return null;
    }

    @Override
    public List<ValueBindDescriptor> bind(int index, Schema schema, Object value) {
        if (value instanceof byte[] || value instanceof ByteBuffer) {
            return List.of(new ValueBindDescriptor(index, ByteArrayUtils.getByteArrayFromValue(value), Types.VARBINARY));
        }
        return super.bind(index, schema, value);
    }
}
