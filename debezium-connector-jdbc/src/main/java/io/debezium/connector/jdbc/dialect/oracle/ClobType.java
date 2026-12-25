/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import java.sql.Types;
import java.util.List;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.type.AbstractType;
import io.debezium.connector.jdbc.type.JdbcType;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * An implementation of {@link JdbcType} for {@code CLOB} and {@code NCLOB} column types.
 *
 * This type is resolved when column or data type propagation is enabled on the source connector.
 * Without it, string values are bound as {@code VARCHAR2}, which Oracle limits to 32767 bytes,
 * and longer values fail with {@code ORA-01461}.
 */
class ClobType extends AbstractType {

    public static final ClobType INSTANCE = new ClobType();

    @Override
    public String[] getRegistrationKeys() {
        return new String[]{ "CLOB", "NCLOB" };
    }

    @Override
    public String getTypeName(Schema schema, boolean isKey) {
        return getDialect().getJdbcTypeName(getJdbcType(schema));
    }

    @Override
    public List<ValueBindDescriptor> bind(int index, Schema schema, Object value) {
        if (value instanceof String) {
            return List.of(new ValueBindDescriptor(index, value, getJdbcType(schema)));
        }
        return super.bind(index, schema, value);
    }

    private int getJdbcType(Schema schema) {
        return getSourceColumnType(schema).filter("NCLOB"::equalsIgnoreCase).isPresent() ? Types.NCLOB : Types.CLOB;
    }
}
