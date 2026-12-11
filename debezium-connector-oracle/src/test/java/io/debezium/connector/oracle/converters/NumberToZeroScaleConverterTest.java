/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.converters;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import io.debezium.doc.FixFor;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;

/**
 * Unit tests for {@link NumberToZeroScaleConverter}, verifying that every decimal mode is supported.
 */
public class NumberToZeroScaleConverterTest {

    private static final BigDecimal VALUE = new BigDecimal(new BigInteger("99999999999999999999999999999999999900"), 0);

    @ParameterizedTest
    @ValueSource(strings = { "precise", "precise_special", "PRECISE_SPECIAL" })
    @FixFor("debezium/dbz#3196")
    public void shouldConvertToZeroScaleDecimalInPreciseModes(String mode) {
        final Registration registration = register(mode);

        final Schema schema = registration.schema.get().optional().build();
        assertThat(schema.name()).isEqualTo(Decimal.LOGICAL_NAME);
        assertThat(schema.parameters()).containsEntry(Decimal.SCALE_FIELD, "0");
        assertThat(registration.converter.get().convert(VALUE)).isEqualTo(VALUE);
        assertThat(registration.converter.get().convert(null)).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = { "double", "string" })
    @FixFor("debezium/dbz#3196")
    public void shouldConvertToZeroScaleValueInOtherModes(String mode) {
        final Registration registration = register(mode);

        final Schema schema = registration.schema.get().optional().build();
        final Object converted = registration.converter.get().convert(VALUE);
        if ("double".equals(mode)) {
            assertThat(schema.type()).isEqualTo(Schema.Type.FLOAT64);
            assertThat(converted).isEqualTo(VALUE.doubleValue());
        }
        else {
            assertThat(schema.type()).isEqualTo(Schema.Type.STRING);
            assertThat(converted).isEqualTo(VALUE.toPlainString());
        }
    }

    private static Registration register(String mode) {
        final Properties props = new Properties();
        props.setProperty(NumberToZeroScaleConverter.DECIMAL_MODE_PROPERTY, mode);

        final NumberToZeroScaleConverter converter = new NumberToZeroScaleConverter();
        converter.configure(props);

        final Registration registration = new Registration();
        converter.converterFor(negativeScaleNumberColumn(), (schema, conv) -> {
            registration.schema.set(schema);
            registration.converter.set(conv);
        });
        assertThat(registration.converter.get()).isNotNull();
        return registration;
    }

    private static RelationalColumn negativeScaleNumberColumn() {
        final RelationalColumn column = Mockito.mock(RelationalColumn.class);
        Mockito.when(column.name()).thenReturn("VAL_NUMBER_36_NEGATIVE_SCALE");
        Mockito.when(column.typeName()).thenReturn("NUMBER");
        Mockito.when(column.length()).thenReturn(OptionalInt.of(36));
        Mockito.when(column.scale()).thenReturn(OptionalInt.of(-2));
        Mockito.when(column.isOptional()).thenReturn(true);
        return column;
    }

    private static class Registration {
        final AtomicReference<SchemaBuilder> schema = new AtomicReference<>();
        final AtomicReference<CustomConverter.Converter> converter = new AtomicReference<>();
    }
}
