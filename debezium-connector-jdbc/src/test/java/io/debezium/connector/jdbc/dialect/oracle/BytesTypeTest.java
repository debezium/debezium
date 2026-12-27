/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.Types;
import java.util.List;

import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Unit tests for the Oracle {@link BytesType} handler.
 */
@Tag("UnitTests")
class BytesTypeTest {

    private static final byte[] DATA = { 1, 2, 3, 4, 5, 6, 7, 8 };

    @Test
    @DisplayName("Should bind byte array as BLOB")
    void shouldBindByteArrayAsBlob() {
        assertBlobBinding(DATA.clone(), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind ByteBuffer from Avro converter as BLOB")
    void shouldBindByteBufferAsBlob() {
        assertBlobBinding(ByteBuffer.wrap(DATA.clone()), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind only the remaining bytes of a ByteBuffer with an offset")
    void shouldBindRemainingBytesOfOffsetByteBuffer() {
        final byte[] expected = { 3, 4, 5, 6 };
        assertBlobBinding(ByteBuffer.wrap(DATA.clone(), 2, 4), expected);
        assertBlobBinding(ByteBuffer.wrap(DATA.clone(), 2, 4).slice(), expected);
        assertBlobBinding(ByteBuffer.wrap(DATA.clone()).position(2).limit(6), expected);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind read-only ByteBuffer as BLOB")
    void shouldBindReadOnlyByteBufferAsBlob() {
        assertBlobBinding(ByteBuffer.wrap(DATA.clone()).asReadOnlyBuffer(), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind direct ByteBuffer as BLOB")
    void shouldBindDirectByteBufferAsBlob() {
        final ByteBuffer buffer = ByteBuffer.allocateDirect(DATA.length);
        buffer.put(DATA).flip();
        assertBlobBinding(buffer, DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should not consume the ByteBuffer when binding")
    void shouldNotConsumeByteBuffer() {
        final ByteBuffer buffer = ByteBuffer.wrap(DATA.clone());
        assertBlobBinding(buffer, DATA);
        assertThat(buffer.position()).isZero();
        assertThat(buffer.remaining()).isEqualTo(DATA.length);
    }

    @Test
    @DisplayName("Should bind null without a target SQL type")
    void shouldBindNull() {
        final List<ValueBindDescriptor> descriptors = BytesType.INSTANCE.bind(1, Schema.OPTIONAL_BYTES_SCHEMA, null);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getValue()).isNull();
        assertThat(descriptors.get(0).getTargetSqlType()).isNull();
    }

    private void assertBlobBinding(Object value, byte[] expected) {
        final List<ValueBindDescriptor> descriptors = BytesType.INSTANCE.bind(1, Schema.OPTIONAL_BYTES_SCHEMA, value);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getTargetSqlType()).isEqualTo(Types.BLOB);
        assertThat(descriptors.get(0).getValue()).isInstanceOf(byte[].class);
        assertThat((byte[]) descriptors.get(0).getValue()).containsExactly(expected);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind empty values as BLOB so that they stay empty and do not become NULL")
    void shouldBindEmptyAsBlob() {
        assertBlobBinding(new byte[0], new byte[0]);
        assertBlobBinding(ByteBuffer.allocate(0), new byte[0]);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind values of any size as BLOB")
    void shouldBindLargeValuesAsBlob() {
        assertBlobBinding(new byte[2001], new byte[2001]);
        assertBlobBinding(ByteBuffer.wrap(new byte[100_000]), new byte[100_000]);
    }
}
