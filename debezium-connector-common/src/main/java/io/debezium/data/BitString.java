/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.data;

import org.apache.kafka.connect.data.SchemaBuilder;

import io.debezium.schema.SchemaFactory;

/**
 * A semantic type for a bit string represented as a string of '0' and '1' characters, most significant bit first.
 *
 * @author Debezium Authors
 */
public class BitString {

    public static final String LOGICAL_NAME = "io.debezium.data.BitString";
    public static final int SCHEMA_VERSION = 1;

    /**
     * Returns a {@link SchemaBuilder} for a bit string.
     *
     * @param length the maximum number of bits
     * @return the schema builder
     */
    public static SchemaBuilder builder(int length) {
        return SchemaFactory.get().datatypeBitStringSchema(length);
    }
}
