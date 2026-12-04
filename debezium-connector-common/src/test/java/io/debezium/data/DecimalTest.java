/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.data;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

class DecimalTest {

    private static final Schema SCHEMA = Decimal.schema();

    @FixFor("debezium/dbz#3196")
    @Test
    void shouldDescribeStructuredDecimalSchema() {
        assertThat(SCHEMA.name()).isEqualTo(Decimal.LOGICAL_NAME);
        assertThat(SCHEMA.version()).isEqualTo(Decimal.SCHEMA_VERSION);
        assertThat(SCHEMA.field(Decimal.VALUE_FIELD).schema().isOptional()).isTrue();
        assertThat(SCHEMA.field(Decimal.SCALE_FIELD).schema().isOptional()).isTrue();
        assertThat(SCHEMA.field(Decimal.SPECIAL_FIELD).schema().isOptional()).isTrue();
    }

    @FixFor("debezium/dbz#3196")
    @Test
    void shouldEncodeAndDecodeFiniteValue() {
        final BigDecimal decimal = new BigDecimal("1.2500");

        final Struct encoded = Decimal.fromLogical(SCHEMA, new SpecialValueDecimal(decimal));

        assertThat(encoded.getBytes(Decimal.VALUE_FIELD)).isEqualTo(decimal.unscaledValue().toByteArray());
        assertThat(encoded.getInt32(Decimal.SCALE_FIELD)).isEqualTo(decimal.scale());
        assertThat(encoded.getString(Decimal.SPECIAL_FIELD)).isNull();
        assertThat(Decimal.toLogical(encoded)).isEqualTo(new SpecialValueDecimal(decimal));
    }

    @FixFor("debezium/dbz#3196")
    @Test
    void shouldEncodeAndDecodeSpecialValues() {
        assertSpecialValue(SpecialValueDecimal.NOT_A_NUMBER, Decimal.NAN);
        assertSpecialValue(SpecialValueDecimal.POSITIVE_INF, Decimal.POSITIVE_INFINITY);
        assertSpecialValue(SpecialValueDecimal.NEGATIVE_INF, Decimal.NEGATIVE_INFINITY);
    }

    @FixFor("debezium/dbz#3196")
    @Test
    void shouldRejectUnknownSpecialValue() {
        final Struct encoded = new Struct(SCHEMA).put(Decimal.SPECIAL_FIELD, "UNKNOWN");

        assertThatThrownBy(() -> Decimal.toLogical(encoded))
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("Unknown special decimal value");
    }

    @FixFor("debezium/dbz#3196")
    @Test
    void shouldRejectMissingValueAndSpecialValue() {
        assertThatThrownBy(() -> Decimal.toLogical(new Struct(SCHEMA)))
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("missing both the numeric value and the special value");
    }

    private static void assertSpecialValue(SpecialValueDecimal specialValue, String expectedEncoding) {
        final Struct encoded = Decimal.fromLogical(SCHEMA, specialValue);

        assertThat(encoded.getBytes(Decimal.VALUE_FIELD)).isNull();
        assertThat(encoded.getInt32(Decimal.SCALE_FIELD)).isNull();
        assertThat(encoded.getString(Decimal.SPECIAL_FIELD)).isEqualTo(expectedEncoding);
        assertThat(Decimal.toLogical(encoded)).isEqualTo(specialValue);
    }
}
