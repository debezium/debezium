/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.serde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.ConnectSchema;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.doc.FixFor;

/**
 * Unit tests for {@link ConnectValueSerde}, exercising exact-runtime-type round-trips for every
 * supported value type, the envelope timestamp, and the failure contract for unsupported types and
 * undecodable bytes.
 *
 * @author Chris Cranford
 */
public class ConnectValueSerdeTest {

    private final ConnectValueSerde serde = new ConnectValueSerde();

    private Object roundTrip(Object value) {
        return serde.deserialize(serde.serialize(value, null, 42L)).value();
    }

    @Test
    public void timestampIsPreserved() {
        assertThat(serde.deserialize(serde.serialize("x", null, 12345L)).timestampMs()).isEqualTo(12345L);
    }

    // The tag byte's offset in the envelope: three magic bytes, the version byte, the timestamp long.
    private static final int TAG_OFFSET = 3 + 1 + 8;

    @Test
    public void nullRoundTrips() {
        assertThat(roundTrip(null)).isNull();
    }

    @Test
    public void typedNullKeepsItsDeclaredTypeInTheStoredBytes() {
        final byte[] intNull = serde.serialize(null, Schema.OPTIONAL_INT32_SCHEMA, 0L);
        final byte[] stringNull = serde.serialize(null, Schema.OPTIONAL_STRING_SCHEMA, 0L);
        final byte[] untypedNull = serde.serialize(null, null, 0L);

        // Typed nulls carry the null flag plus a type-specific tag; without a schema the plain null tag
        // is written as before.
        assertThat(intNull[TAG_OFFSET] & 0x80).isNotZero();
        assertThat(stringNull[TAG_OFFSET] & 0x80).isNotZero();
        assertThat(intNull[TAG_OFFSET]).isNotEqualTo(stringNull[TAG_OFFSET]);
        assertThat(untypedNull[TAG_OFFSET]).isZero();
    }

    @Test
    public void typedNullDeserializesToNullWithItsTimestamp() {
        final byte[] bytes = serde.serialize(null, Schema.OPTIONAL_INT64_SCHEMA, 7L);
        assertThat(serde.deserialize(bytes).value()).isNull();
        assertThat(serde.deserialize(bytes).timestampMs()).isEqualTo(7L);
    }

    @Test
    public void logicalDecimalNullIsTypedAsDecimalNotBytes() {
        // Connect's Decimal has Schema.Type.BYTES; the logical name must win so a null decimal is not
        // conflated with a null raw-bytes column.
        final byte[] decimalNull = serde.serialize(null, Decimal.builder(2).optional().build(), 0L);
        final byte[] bytesNull = serde.serialize(null, Schema.OPTIONAL_BYTES_SCHEMA, 0L);
        assertThat(decimalNull[TAG_OFFSET]).isNotEqualTo(bytesNull[TAG_OFFSET]);
    }

    @Test
    public void nullListElementsAreTypedFromTheArraySchema() {
        final Schema listSchema = SchemaBuilder.array(Schema.OPTIONAL_INT32_SCHEMA).optional().build();
        final List<Object> list = Arrays.asList(1, null, 3);
        assertThat(serde.deserialize(serde.serialize(list, listSchema, 0L)).value()).isEqualTo(list);
    }

    @Test
    public void primitivesRoundTripWithExactRuntimeTypes() {
        assertThat(roundTrip("hello")).isEqualTo("hello");
        assertThat(roundTrip(Boolean.TRUE)).isEqualTo(Boolean.TRUE);
        assertThat(roundTrip((byte) 7)).isInstanceOf(Byte.class).isEqualTo((byte) 7);
        assertThat(roundTrip((short) 7)).isInstanceOf(Short.class).isEqualTo((short) 7);
        assertThat(roundTrip(7)).isInstanceOf(Integer.class).isEqualTo(7);
        assertThat(roundTrip(7L)).isInstanceOf(Long.class).isEqualTo(7L);
        assertThat(roundTrip(7.5f)).isInstanceOf(Float.class).isEqualTo(7.5f);
        assertThat(roundTrip(7.5d)).isInstanceOf(Double.class).isEqualTo(7.5d);
    }

    @Test
    public void integerDoesNotWidenToLong() {
        // Struct.put validates the exact runtime class, so an Integer must never come back as a Long.
        assertThat(roundTrip(7).getClass()).isEqualTo(Integer.class);
        assertThat(roundTrip(7L).getClass()).isEqualTo(Long.class);
    }

    @Test
    public void byteArrayAndByteBufferKeepTheirDistinctTypes() {
        final Object array = roundTrip(new byte[]{ 1, 2, 3 });
        assertThat(array).isInstanceOf(byte[].class);
        assertThat((byte[]) array).containsExactly(1, 2, 3);

        final Object buffer = roundTrip(ByteBuffer.wrap(new byte[]{ 4, 5, 6 }));
        assertThat(buffer).isInstanceOf(ByteBuffer.class);
        assertThat(((ByteBuffer) buffer).array()).containsExactly(4, 5, 6);
    }

    @Test
    public void byteBufferSerializationDoesNotConsumeTheBuffer() {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        serde.serialize(buffer, null, 0L);
        assertThat(buffer.remaining()).isEqualTo(3);
    }

    @Test
    public void stringsLargerThanSixtyFourKilobytesRoundTrip() {
        // writeUTF would fail here; LOB values routinely exceed 64KB.
        final String large = "x".repeat(100_000);
        assertThat(roundTrip(large)).isEqualTo(large);
    }

    @Test
    public void bigDecimalPreservesScaleAndValue() {
        final BigDecimal decimal = new BigDecimal("12345.6789");
        final Object result = roundTrip(decimal);
        assertThat(result).isInstanceOf(BigDecimal.class);
        assertThat(result).isEqualTo(decimal);
        assertThat(((BigDecimal) result).scale()).isEqualTo(4);
    }

    @Test
    public void bigIntegerRoundTrips() {
        final BigInteger bigInteger = new BigInteger("123456789012345678901234567890");
        assertThat(roundTrip(bigInteger)).isEqualTo(bigInteger);
    }

    @Test
    public void dateRoundTrips() {
        final Date date = new Date(1_700_000_000_000L);
        final Object result = roundTrip(date);
        assertThat(result.getClass()).isEqualTo(Date.class);
        assertThat(result).isEqualTo(date);
    }

    @Test
    public void sqlDateSubclassesAreRejectedRatherThanChangingType() {
        // java.sql.Timestamp would silently round-trip as java.util.Date; it is rejected instead so the
        // caller can skip storing the value.
        assertThatThrownBy(() -> serde.serialize(new java.sql.Timestamp(0L), null, 0L))
                .isInstanceOf(DebeziumException.class);
    }

    @Test
    public void variableScaleDecimalStructRoundTripsWithSchema() {
        final Struct struct = VariableScaleDecimal.fromLogical(VariableScaleDecimal.schema(), new BigDecimal("42.4242"));
        final Object result = roundTrip(struct);
        assertThat(result).isInstanceOf(Struct.class);
        final Struct resultStruct = (Struct) result;
        assertThat(resultStruct.schema().name()).isEqualTo(VariableScaleDecimal.LOGICAL_NAME);
        assertThat(VariableScaleDecimal.toLogical(resultStruct).getDecimalValue())
                .isEqualTo(VariableScaleDecimal.toLogical(struct).getDecimalValue());
    }

    @Test
    public void nestedListsAndMapsRoundTrip() {
        final List<Object> list = List.of(1, "two", List.of(3L));
        assertThat(roundTrip(list)).isEqualTo(list);

        final Map<Object, Object> map = Map.of("a", 1, "b", Map.of("c", 2L));
        assertThat(roundTrip(map)).isEqualTo(map);
    }

    @Test
    public void unsupportedTypeThrows() {
        assertThatThrownBy(() -> serde.serialize(new Object(), null, 0L))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Unsupported");
    }

    @Test
    public void serializedValuesStartWithTheDebeziumMagicBytes() {
        final byte[] bytes = serde.serialize("x", null, 0L);
        assertThat(bytes[0]).isEqualTo((byte) 'D');
        assertThat(bytes[1]).isEqualTo((byte) 'B');
        assertThat(bytes[2]).isEqualTo((byte) 'Z');
    }

    @Test
    public void bytesWithoutTheMagicPrefixThrow() {
        final byte[] bytes = serde.serialize("x", null, 0L);
        bytes[0] = 99;
        assertThatThrownBy(() -> serde.deserialize(bytes))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("magic");
    }

    @Test
    public void unknownFormatVersionThrows() {
        final byte[] bytes = serde.serialize("x", null, 0L);
        // The version byte follows the three magic bytes.
        bytes[3] = 99;
        assertThatThrownBy(() -> serde.deserialize(bytes))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("version");
    }

    @Test
    public void truncatedBytesThrow() {
        final byte[] bytes = serde.serialize("hello world", null, 0L);
        final byte[] truncated = new byte[bytes.length - 5];
        System.arraycopy(bytes, 0, truncated, 0, truncated.length);
        assertThatThrownBy(() -> serde.deserialize(truncated)).isInstanceOf(DebeziumException.class);
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void mapInKeyStructUsesDistinctKeyTagFromList() {
        final Schema mapSchema = SchemaBuilder.struct()
                .field("f1", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA).build())
                .build();
        final Schema listSchema = SchemaBuilder.struct()
                .field("f1", SchemaBuilder.array(Schema.STRING_SCHEMA).build())
                .build();

        final Struct mapStruct = new Struct(mapSchema).put("f1", Map.of("k", "v"));
        final Struct listStruct = new Struct(listSchema).put("f1", List.of("k", "v"));

        final byte[] mapBytes = serde.serializeStructIdentity(mapStruct);
        final byte[] listBytes = serde.serializeStructIdentity(listStruct);

        assertThat(mapBytes).isNotEqualTo(listBytes);
        // The first 16 bytes are the schema fingerprint; the 17th byte is the field value tag.
        final byte mapTag = mapBytes[16];
        final byte listTag = listBytes[16];
        assertThat(mapTag).isEqualTo((byte) 15);
        assertThat(listTag).isEqualTo((byte) 14);
        assertThat(mapTag).isNotEqualTo(listTag);
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void corruptedNegativeLengthThrowsDebeziumException() {
        // Construct bytes with DBZ magic, format version 1, timestamp 0, TAG_STRING (1), and negative length (-1).
        final byte[] corrupted = new byte[]{
                'D', 'B', 'Z', 1,
                0, 0, 0, 0, 0, 0, 0, 0,
                1,
                (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF
        };
        assertThatThrownBy(() -> serde.deserialize(corrupted))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Invalid negative byte array length");
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void emptyStructIdentityHandledSafely() {
        final Schema schema = SchemaBuilder.struct().build();
        final Struct struct = new Struct(schema);
        final byte[] bytes = serde.serializeStructIdentity(struct);
        assertThat(bytes).isNotNull();
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void byteArrayLengthBeyondRemainingBytesThrows() {
        final byte[] bytes = serde.serialize("abc", null, 0L);
        // Overwrite the string's length prefix, which follows the tag byte, with a value larger than the remaining bytes.
        ByteBuffer.wrap(bytes, TAG_OFFSET + 1, Integer.BYTES).putInt(100);
        assertThatThrownBy(() -> serde.deserialize(bytes))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Invalid byte array length: 100");
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void emptyStringAndByteArrayRoundTrip() {
        // A zero length prefix is the lower boundary of the length checks and must remain valid.
        assertThat(roundTrip("")).isEqualTo("");
        assertThat((byte[]) roundTrip(new byte[0])).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void mapInKeyStructIdentityIgnoresInsertionOrderButNotContent() {
        final Schema schema = SchemaBuilder.struct()
                .field("f1", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.INT32_SCHEMA).build())
                .build();

        final Map<String, Integer> ab = new LinkedHashMap<>();
        ab.put("a", 1);
        ab.put("b", 2);
        final Map<String, Integer> ba = new LinkedHashMap<>();
        ba.put("b", 2);
        ba.put("a", 1);

        final byte[] abBytes = serde.serializeStructIdentity(new Struct(schema).put("f1", ab));
        final byte[] baBytes = serde.serializeStructIdentity(new Struct(schema).put("f1", ba));
        final byte[] otherBytes = serde.serializeStructIdentity(new Struct(schema).put("f1", Map.of("a", 1, "b", 3)));

        assertThat(abBytes).isEqualTo(baBytes);
        assertThat(abBytes).isNotEqualTo(otherBytes);
    }

    @Test
    @FixFor("debezium/dbz#2609")
    public void arraySchemaWithoutValueSchemaInKeyStructIsFingerprinted() {
        // SchemaBuilder.array rejects a null value schema, but ConnectSchema can be constructed with one directly.
        final Schema arraySchema = new ConnectSchema(Schema.Type.ARRAY, true, null, null, null, null, null, null, null, null);
        final Schema schema = SchemaBuilder.struct().field("f1", arraySchema).build();

        final byte[] first = serde.serializeStructIdentity(new Struct(schema));
        final byte[] second = serde.serializeStructIdentity(new Struct(schema));

        assertThat(first).isEqualTo(second);
    }

    @Test
    @FixFor("debezium/dbz#3382")
    public void nullKeyFieldWithDefaultHasDistinctIdentityFromDefaultValue() {
        final Schema nestedSchema = SchemaBuilder.struct()
                .field("code", SchemaBuilder.string().optional().defaultValue("dflt").build())
                .build();
        final Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("k", SchemaBuilder.string().optional().defaultValue("dflt").build())
                .field("nested", nestedSchema)
                .build();

        final Struct nullKey = new Struct(schema).put("id", 1).put("k", null)
                .put("nested", new Struct(nestedSchema).put("code", "a"));
        final Struct defaultKey = new Struct(schema).put("id", 1).put("k", "dflt")
                .put("nested", new Struct(nestedSchema).put("code", "a"));
        final Struct nullNestedKey = new Struct(schema).put("id", 1).put("k", "a")
                .put("nested", new Struct(nestedSchema).put("code", null));
        final Struct defaultNestedKey = new Struct(schema).put("id", 1).put("k", "a")
                .put("nested", new Struct(nestedSchema).put("code", "dflt"));

        assertThat(serde.serializeStructIdentity(nullKey)).isNotEqualTo(serde.serializeStructIdentity(defaultKey));
        assertThat(serde.serializeStructIdentity(nullNestedKey)).isNotEqualTo(serde.serializeStructIdentity(defaultNestedKey));
        assertThat(serde.serializeStructIdentity(nullKey)).isEqualTo(serde.serializeStructIdentity(new Struct(schema).put("id", 1)
                .put("k", null).put("nested", new Struct(nestedSchema).put("code", "a"))));
    }
}
