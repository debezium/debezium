/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Unit tests for the MySQL {@link BytesType}, which relies on the {@code ByteBuffer} handling of
 * {@link io.debezium.connector.jdbc.type.AbstractBytesType}.
 */
@Tag("UnitTests")
class BytesTypeTest {

    private static final byte[] DATA = { 1, 2, 3, 4, 5, 6, 7, 8 };

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind ByteBuffer from Avro converter as byte array")
    void shouldBindByteBuffer() {
        assertBinding(ByteBuffer.wrap(DATA.clone()), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind only the remaining bytes of a ByteBuffer with an offset")
    void shouldBindRemainingBytesOfOffsetByteBuffer() {
        final byte[] expected = { 3, 4, 5, 6 };
        assertBinding(ByteBuffer.wrap(DATA.clone(), 2, 4), expected);
        assertBinding(ByteBuffer.wrap(DATA.clone(), 2, 4).slice(), expected);
        assertBinding(ByteBuffer.wrap(DATA.clone()).position(2).limit(6), expected);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind read-only ByteBuffer")
    void shouldBindReadOnlyByteBuffer() {
        assertBinding(ByteBuffer.wrap(DATA.clone()).asReadOnlyBuffer(), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind direct ByteBuffer")
    void shouldBindDirectByteBuffer() {
        final ByteBuffer buffer = ByteBuffer.allocateDirect(DATA.length);
        buffer.put(DATA).flip();
        assertBinding(buffer, DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should not consume the ByteBuffer when binding")
    void shouldNotConsumeByteBuffer() {
        final ByteBuffer buffer = ByteBuffer.wrap(DATA.clone());
        assertBinding(buffer, DATA);
        assertThat(buffer.position()).isZero();
        assertThat(buffer.remaining()).isEqualTo(DATA.length);
    }

    private void assertBinding(Object value, byte[] expected) {
        final List<ValueBindDescriptor> descriptors = BytesType.INSTANCE.bind(1, Schema.OPTIONAL_BYTES_SCHEMA, value);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getIndex()).isEqualTo(1);
        assertThat(descriptors.get(0).getTargetSqlType()).isNull();
        assertThat(descriptors.get(0).getValue()).isInstanceOf(byte[].class);
        assertThat((byte[]) descriptors.get(0).getValue()).containsExactly(expected);
    }
}
