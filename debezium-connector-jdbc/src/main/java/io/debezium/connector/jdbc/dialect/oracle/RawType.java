/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.type.AbstractBytesType;
import io.debezium.connector.jdbc.type.JdbcType;

/**
 * An implementation of {@link JdbcType} for Oracle {@code RAW} columns.
 *
 * Kafka Connect has only one type for binary data ({@code BYTES}), which {@link BytesType} writes as {@code BLOB}.
 * When the source connector sends the column type ({@code column.propagate.source.type} or
 * {@code datatype.propagate.source.type}), a {@code RAW} key column is created as {@code RAW(n)}: a {@code BLOB}
 * cannot be a primary key. Key values are bound without a SQL type by
 * {@link OracleDatabaseDialect}, other values as BLOB, see {@link BytesType}.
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
        if (!isKey) {
            // Non-key binary values keep the BLOB mapping, RAW is only needed where a BLOB is not allowed
            return BytesType.INSTANCE.getTypeName(schema, isKey);
        }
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
}
