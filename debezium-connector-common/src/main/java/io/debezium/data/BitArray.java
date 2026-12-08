/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.data;

import org.apache.kafka.connect.data.SchemaBuilder;

import io.debezium.schema.SchemaFactory;

/**
 * A semantic type for a bit string represented as an array of booleans, most significant bit first.
 *
 * @author Debezium Authors
 */
public class BitArray {

    public static final String LOGICAL_NAME = "io.debezium.data.BitArray";
    public static final int SCHEMA_VERSION = 1;

    /**
     * Returns a {@link SchemaBuilder} for a bit array.
     *
     * @param length the maximum number of bits
     * @return the schema builder
     */
    public static SchemaBuilder builder(int length) {
        return SchemaFactory.get().datatypeBitArraySchema(length);
    }
}
