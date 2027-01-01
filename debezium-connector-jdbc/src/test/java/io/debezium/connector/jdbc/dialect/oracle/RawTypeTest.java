/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

/**
 * Unit tests for the Oracle {@link RawType} handler.
 */
@Tag("UnitTests")
class RawTypeTest {

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should be registered for the RAW source column type")
    void shouldRegisterForRawColumnType() {
        assertThat(RawType.INSTANCE.getRegistrationKeys()).containsExactly("RAW");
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
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should keep BLOB for non-key RAW values")
    void shouldUseBlobForNonKey() {
        assertThat(RawType.INSTANCE.getTypeName(Schema.BYTES_SCHEMA, false)).isEqualTo("blob");
    }
}
