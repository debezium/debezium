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
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Unit tests for the Oracle {@link RawType} handler.
 */
@Tag("UnitTests")
class RawTypeTest {

    private static final byte[] DATA = { 1, 2, 3, 4, 5, 6, 7, 8 };

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should be registered for the RAW source column type")
    void shouldRegisterForRawColumnType() {
        assertThat(RawType.INSTANCE.getRegistrationKeys()).containsExactly("RAW");
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind byte array as RAW")
    void shouldBindByteArrayAsRaw() {
        assertRawBinding(DATA.clone(), DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind ByteBuffer as RAW")
    void shouldBindByteBufferAsRaw() {
        assertRawBinding(ByteBuffer.wrap(DATA.clone()), DATA);
        assertRawBinding(ByteBuffer.wrap(DATA.clone(), 2, 4), new byte[]{ 3, 4, 5, 6 });
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should use the source column size in the type name")
    void shouldUseSourceColumnSize() {
        final Schema withSize = SchemaBuilder.bytes()
                .parameter("__debezium.source.column.type", "RAW")
                .parameter("__debezium.source.column.length", "16")
                .build();
        assertThat(RawType.INSTANCE.getTypeName(withSize, true)).isEqualTo("raw(16)");
        assertThat(RawType.INSTANCE.getTypeName(Schema.BYTES_SCHEMA, true)).isEqualTo("raw(2000)");
    }

    @Test
    @DisplayName("Should bind null without a target SQL type")
    void shouldBindNull() {
        final List<ValueBindDescriptor> descriptors = RawType.INSTANCE.bind(1, Schema.OPTIONAL_BYTES_SCHEMA, null);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getValue()).isNull();
    }

    private void assertRawBinding(Object value, byte[] expected) {
        final List<ValueBindDescriptor> descriptors = RawType.INSTANCE.bind(1, Schema.BYTES_SCHEMA, value);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getIndex()).isEqualTo(1);
        assertThat(descriptors.get(0).getTargetSqlType()).isEqualTo(Types.VARBINARY);
        assertThat((byte[]) descriptors.get(0).getValue()).containsExactly(expected);
    }
}
