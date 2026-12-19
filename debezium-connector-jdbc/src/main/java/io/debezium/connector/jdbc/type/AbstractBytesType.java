/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.type;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.jdbc.util.ByteArrayUtils;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * An abstract {@link JdbcType} implementation for {@code BYTES} column types.
 *
 * @author Chris Cranford
 */
public abstract class AbstractBytesType extends AbstractType {

    @Override
    public String[] getRegistrationKeys() {
        return new String[]{ "BYTES" };
    }

    @Override
    public List<ValueBindDescriptor> bind(int index, Schema schema, Object value) {
        if (value instanceof ByteBuffer) {
            // Copy only the remaining bytes; the backing array may be larger than the value,
            // offset, read-only or absent (direct buffer).
            return List.of(new ValueBindDescriptor(index, ByteArrayUtils.getByteArrayFromValue(value)));
        }
        return super.bind(index, schema, value);
    }
}
