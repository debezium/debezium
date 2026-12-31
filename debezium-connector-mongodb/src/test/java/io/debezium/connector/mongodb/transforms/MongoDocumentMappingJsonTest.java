/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.transforms;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.bson.BsonDocument;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.connector.mongodb.transforms.MongoToRelationalMapper.JsonOutputMode;
import io.debezium.connector.mongodb.transforms.MongoToRelationalMapper.UnsupportedSourceTypeHandlingMode;
import io.debezium.doc.FixFor;

class MongoDocumentMappingJsonTest {

    private static final JsonWriterSettings CANONICAL = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final String MAPPING = """
            {"document_json":{"path":"","type":"io.debezium.data.Json"},
             "selected":{"path":"/v","type":"io.debezium.data.Json"},
             "alias":{"path":"/v","type":"io.debezium.data.Json"}}
            """;
    private static final String STRING_MAPPING = """
            {"document":{"path":"","type":"string"},
             "selected":{"path":"/v","type":"string"},
             "json":{"path":"/v","type":"io.debezium.data.Json"}}
            """;
    private static final String SELECTED_STRING_MAPPING = "{\"selected\":{\"path\":\"/v\",\"type\":\"string\"}}";
    private static final Set<BsonType> STRING_TYPES = EnumSet.of(BsonType.STRING, BsonType.OBJECT_ID, BsonType.INT32, BsonType.INT64,
            BsonType.DOUBLE, BsonType.DECIMAL128, BsonType.BOOLEAN, BsonType.DATE_TIME);

    @ParameterizedTest
    @ValueSource(strings = {
            "{ \"age\" : 30, \"date\" : {\"$date\":0} }",
            "{\"age\":{\"$numberInt\":\"30\"},\"date\":{\"$date\":{\"$numberLong\":\"0\"}}}",
            "{\"age\":30,\"date\":{\"$date\":\"1970-01-01T00:00:00Z\"}}",
            "[ 1, true, {\"x\":\"y\"} ]", "[]", "{}", "true", "false", "null",
            "\"Seoul 서울 🙂 \\u0061 \\\" \\\\ /\"", "\"\"",
            "9223372036854775807", "-0.0", "1.234567890123456789", "1e+03",
            "NaN", "Infinity", "-Infinity", "{\"$numberDouble\":\"NaN\"}",
            "{\"$numberDecimal\":\"12345678901234567890.12345678901234\"}"
    })
    @FixFor("debezium/dbz#1715")
    void shouldPreserveIncomingJsonWithoutReserializing(String selected) {
        final var json = " \n{\"v\":" + selected + ",\"tail\":false} \n";
        final var mapping = new MongoDocumentMapping("shop.orders", MAPPING);
        final var result = convert(mapping, json);
        final var expected = selected.equals("null") ? null : selected;
        assertThat(result.getString("document_json")).isEqualTo(json);
        assertThat(result.getString("selected")).isEqualTo(expected);
        assertThat(result.getString("alias")).isEqualTo(expected);
    }

    @ParameterizedTest
    @EnumSource(value = JsonMode.class, names = { "STRICT", "RELAXED", "EXTENDED" })
    @FixFor("debezium/dbz#1715")
    void shouldApplyOneOutputPolicyToRootAndNestedBsonTypes(JsonMode inputMode) {
        final var document = MongoBsonTypeTestData.values();
        final var settings = JsonWriterSettings.builder().outputMode(inputMode).build();
        final var json = new BsonDocument("v", document).toJson(settings);
        final var input = convert(new MongoDocumentMapping("shop.orders", MAPPING, JsonOutputMode.INPUT), json);
        assertThat(input.getString("document_json")).isEqualTo(json);
        assertThat(input.getString("selected")).isEqualTo(document.toJson(settings));

        final var canonical = convert(new MongoDocumentMapping("shop.orders", MAPPING, JsonOutputMode.CANONICAL), json);
        final var parsed = BsonDocument.parse(json);
        assertThat(canonical.getString("document_json")).isEqualTo(parsed.toJson(CANONICAL));
        assertThat(canonical.getString("selected")).isEqualTo(parsed.getDocument("v").toJson(CANONICAL));
        assertThat(canonical.getString("alias")).isEqualTo(canonical.getString("selected"));
    }

    @Test
    @FixFor("debezium/dbz#1715")
    void shouldCoverEveryStorableBsonType() {
        final var types = EnumSet.allOf(BsonType.class);
        types.remove(BsonType.END_OF_DOCUMENT);
        assertThat(MongoBsonTypeTestData.values().values()).extracting(BsonValue::getBsonType)
                .containsAll(types);
    }

    @ParameterizedTest
    @EnumSource(value = JsonMode.class, names = { "STRICT", "RELAXED", "EXTENDED" })
    @FixFor("debezium/dbz#1715")
    void shouldProjectEveryBsonValueIndividually(JsonMode inputMode) {
        final var settings = JsonWriterSettings.builder().outputMode(inputMode).build();
        for (var entry : MongoBsonTypeTestData.values().entrySet()) {
            final var json = new BsonDocument("v", entry.getValue()).toJson(settings);
            final var parsed = BsonDocument.parse(json);
            for (JsonOutputMode outputMode : JsonOutputMode.values()) {
                final var result = convert(new MongoDocumentMapping("shop.orders", MAPPING, outputMode), json);
                final var expected = outputMode == JsonOutputMode.INPUT ? json : parsed.toJson(CANONICAL);
                assertThat(result.getString("document_json")).as("%s / %s / %s root", inputMode, outputMode, entry.getKey()).isEqualTo(expected);
                final var fragment = entry.getValue().isNull() ? null : expected.substring(6, expected.length() - 1);
                assertThat(result.getString("selected")).as("%s / %s / %s value", inputMode, outputMode, entry.getKey()).isEqualTo(fragment);
            }
        }
    }

    @ParameterizedTest
    @CsvSource(value = {
            "30|{\"$numberInt\": \"30\"}",
            "1e+03|{\"$numberDouble\": \"1000.0\"}",
            "NaN|{\"$numberDouble\": \"NaN\"}",
            "Infinity|{\"$numberDouble\": \"Infinity\"}",
            "-Infinity|{\"$numberDouble\": \"-Infinity\"}",
            "[1,true]|[{\"$numberInt\": \"1\"}, true]",
            "\"hello\"|\"hello\""
    }, delimiter = '|')
    @FixFor("debezium/dbz#1715")
    void shouldCanonicalizeScalarAndArrayValues(String value, String expected) {
        final var json = "{\"v\":" + value + "}";
        final var result = convert(new MongoDocumentMapping("shop.orders", MAPPING, JsonOutputMode.CANONICAL), json);
        assertThat(result.getString("selected")).isEqualTo(expected);
        assertThat(result.getString("document_json")).isEqualTo("{\"v\": " + expected + "}");
    }

    @ParameterizedTest
    @CsvSource(value = {
            "/a~1b|a/b", "/a~0b|a~b", "/~01|~1", "/a.b|a.b", "/a,b|a,b", "/a:b|a:b", "/a=b|a=b",
            "/$price|$price", "/고객|고객", "/a\"b|a\"b", "/a\\b|a\\b", "/|''"
    }, delimiter = '|')
    @FixFor("debezium/dbz#1715")
    void shouldPreserveJsonSelectedThroughEscapedAndLiteralPaths(String pointer, String field) throws JsonProcessingException {
        final var mapper = new ObjectMapper();
        final var mapping = new MongoDocumentMapping("shop.orders",
                mapper.writeValueAsString(Map.of("selected", Map.of("path", pointer, "type", "io.debezium.data.Json"))));
        final var json = "{\"prefix\":\"🙂\"," + mapper.writeValueAsString(field) + ":[ 1, 2 ]}";
        assertThat(convert(mapping, json).getString("selected")).isEqualTo("[ 1, 2 ]");
    }

    @ParameterizedTest
    @EnumSource(JsonOutputMode.class)
    @FixFor("debezium/dbz#1715")
    void shouldPreserveBsonPathAndNullSemantics(JsonOutputMode mode) {
        final var mapping = new MongoDocumentMapping("shop.orders", """
                {"id":{"path":"/_id","type":"io.debezium.data.Json"},
                 "wrapper":{"path":"/_id/$oid","type":"io.debezium.data.Json"},
                 "date_wrapper":{"path":"/date/$date","type":"io.debezium.data.Json"},
                 "literal":{"path":"/$price","type":"io.debezium.data.Json"},
                 "nested":{"path":"/items/0/sku","type":"io.debezium.data.Json"},
                 "leading_zero":{"path":"/items/01","type":"io.debezium.data.Json"},
                 "overflow":{"path":"/items/999999999999999999999","type":"io.debezium.data.Json"},
                 "out_of_range":{"path":"/items/2","type":"io.debezium.data.Json"},
                 "absent":{"path":"/absent","type":"io.debezium.data.Json"},
                 "null_value":{"path":"/nil","type":"io.debezium.data.Json"}}
                """, mode);
        final var result = convert(mapping, """
                {"_id":{"$oid":"507f1f77bcf86cd799439011"},"date":{"$date":0},"$price":"literal",
                 "items":[{"sku":"first"},"second"],"nil":null}
                """);
        assertThat(BsonDocument.parse("{\"v\":" + result.getString("id") + "}").getObjectId("v").getValue().toHexString())
                .isEqualTo("507f1f77bcf86cd799439011");
        assertThat(result.getString("literal")).isEqualTo("\"literal\"");
        assertThat(result.getString("nested")).isEqualTo("\"first\"");
        for (String field : List.of("wrapper", "date_wrapper", "leading_zero", "overflow", "out_of_range", "absent", "null_value")) {
            assertThat(result.get(field)).as(field).isNull();
        }
        final var object = convert(mapping, "{\"items\":{\"0\":{\"sku\":\"object\"},\"01\":\"literal key\"}}");
        assertThat(object.getString("nested")).isEqualTo("\"object\"");
        assertThat(object.getString("leading_zero")).isEqualTo("\"literal key\"");
        assertThat(convert(mapping, "{\"items\":\"scalar\"}").get("nested")).isNull();
        assertThat(mapping.convert(null, null)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#1715")
    void shouldExtractOverlappingPathsAndUseTheLastDuplicateField() {
        final var mapping = new MongoDocumentMapping("shop.orders", """
                {"parent":{"path":"/items","type":"io.debezium.data.Json"},
                 "child":{"path":"/items/0","type":"io.debezium.data.Json"},
                 "leaf":{"path":"/items/0/n","type":"io.debezium.data.Json"}}
                """);
        final var result = convert(mapping, "{\"items\":[0],\"items\":[ {\"n\":1,\"n\":2}, [] ]}");
        assertThat(result.getString("parent")).isEqualTo("[ {\"n\":1,\"n\":2}, [] ]");
        assertThat(result.getString("child")).isEqualTo("{\"n\":1,\"n\":2}");
        assertThat(result.getString("leaf")).isEqualTo("2");
    }

    @Test
    @FixFor("debezium/dbz#1715")
    void shouldPreserveFragmentsAcrossParserBuffers() {
        final var selected = "{\"text\":\"" + "서울 🙂 \\u0061 ".repeat(2_000) + "\",\"n\":1e+03}";
        final var json = "{\"prefix\":\"" + "🙂".repeat(5_000) + "\",\"v\":" + selected + "}";
        final var result = convert(new MongoDocumentMapping("shop.orders", MAPPING), json);
        assertThat(result.getString("document_json")).isEqualTo(json);
        assertThat(result.getString("selected")).isEqualTo(selected);
        assertThat(result.getString("alias")).isEqualTo(selected);
    }

    @Test
    @FixFor("debezium/dbz#1715")
    void shouldRejectTrailingContentWhenExtractingJson() {
        final var mapping = new MongoDocumentMapping("shop.orders", MAPPING);
        assertThatThrownBy(() -> convert(mapping, "{\"v\":1} {\"v\":2}"))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("selected")
                .hasRootCauseMessage("Unexpected trailing content in the incoming MongoDB document JSON");
    }

    @ParameterizedTest
    @EnumSource(value = JsonMode.class, names = { "STRICT", "RELAXED", "EXTENDED" })
    @FixFor("debezium/dbz#3019")
    void shouldWriteUnsupportedStringValuesAsJson(JsonMode inputMode) {
        final var settings = JsonWriterSettings.builder().outputMode(inputMode).build();
        for (var entry : MongoBsonTypeTestData.values().entrySet()) {
            final var json = new BsonDocument("v", entry.getValue()).toJson(settings);
            final var parsed = BsonDocument.parse(json);
            for (JsonOutputMode outputMode : JsonOutputMode.values()) {
                final var mapping = new MongoDocumentMapping("shop.orders", STRING_MAPPING, outputMode, UnsupportedSourceTypeHandlingMode.JSON);
                final var result = convert(mapping, json);
                final var description = inputMode + " / " + outputMode + " / " + entry.getKey();
                // The root pointer selects a document, so it uses the same representation as a root-pointer JSON field.
                assertThat(result.getString("document")).as(description).isEqualTo(outputMode == JsonOutputMode.INPUT ? json : parsed.toJson(CANONICAL));
                final var selected = parsed.get("v");
                if (selected.isNull()) {
                    assertThat(result.get("selected")).as(description).isNull();
                }
                else if (STRING_TYPES.contains(selected.getBsonType())) {
                    final var unchanged = convert(new MongoDocumentMapping("shop.orders", SELECTED_STRING_MAPPING, outputMode), json);
                    assertThat(result.getString("selected")).as(description).isEqualTo(unchanged.getString("selected"));
                }
                else {
                    assertThat(result.getString("selected")).as(description).isEqualTo(result.getString("json"));
                }
                assertThat(mapping.schema().field("selected").schema()).isEqualTo(Schema.OPTIONAL_STRING_SCHEMA);
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldRejectUnsupportedStringValuesByDefault() {
        final var mapping = new MongoDocumentMapping("shop.orders", SELECTED_STRING_MAPPING);
        for (var entry : MongoBsonTypeTestData.values().entrySet()) {
            final var value = entry.getValue();
            final var json = new BsonDocument("v", value).toJson(CANONICAL);
            if (value.isNull() || STRING_TYPES.contains(value.getBsonType())) {
                assertThatCode(() -> convert(mapping, json)).as(entry.getKey()).doesNotThrowAnyException();
            }
            else {
                assertThatThrownBy(() -> convert(mapping, json)).as(entry.getKey())
                        .isInstanceOf(DataException.class)
                        .hasMessageContaining("selected")
                        .rootCause().hasMessageContaining("unsupported.source.type.handling.mode");
            }
        }
    }

    @ParameterizedTest
    @CsvSource(value = {
            "\"abc\"|abc",
            "{\"$oid\":\"507f1f77bcf86cd799439011\"}|507f1f77bcf86cd799439011",
            "{\"$numberInt\":\"42\"}|42",
            "{\"$numberLong\":\"4294967296\"}|4294967296",
            "{\"$numberDouble\":\"1.25\"}|1.25",
            "{\"$numberDecimal\":\"19.90\"}|19.90",
            "true|true",
            "{\"$date\":0}|1970-01-01T00:00:00Z"
    }, delimiter = '|')
    @FixFor("debezium/dbz#3019")
    void shouldPreserveScalarStringConversions(String value, String expected) {
        final var json = "{\"v\":" + value + "}";
        for (JsonOutputMode output : JsonOutputMode.values()) {
            for (UnsupportedSourceTypeHandlingMode mode : UnsupportedSourceTypeHandlingMode.values()) {
                final var mapping = new MongoDocumentMapping("shop.orders", SELECTED_STRING_MAPPING, output, mode);
                assertThat(convert(mapping, json).getString("selected")).as("%s / %s", output, mode).isEqualTo(expected);
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldExtractOnlyRequiredInputJsonFragmentsPerDocument() {
        final var mapping = new MongoDocumentMapping("shop.orders", """
                {"document":{"path":"","type":"string"},
                 "name":{"path":"/name","type":"string"},
                 "name_json":{"path":"/name","type":"io.debezium.data.Json"},
                 "text":{"path":"/text","type":"string"},
                 "tags":{"path":"/tags","type":"string"},
                 "wrapper":{"path":"/payload/$binary/base64","type":"string"},
                 "missing":{"path":"/missing","type":"string"},
                 "nil":{"path":"/nil","type":"string"}}
                """, JsonOutputMode.INPUT, UnsupportedSourceTypeHandlingMode.JSON);
        final var json = """
                {"name":"red","text":"plain","tags":[ 1 ],"payload":{"$binary":{"base64":"AQID","subType":"00"}},"nil":null}
                """;
        assertThat(mapping.inputJsonPaths(BsonDocument.parse(json))).containsExactlyInAnyOrder("/name", "/tags");
        final var result = convert(mapping, json);
        assertThat(result.getString("name")).isEqualTo("red");
        assertThat(result.getString("name_json")).isEqualTo("\"red\"");
        assertThat(result.getString("tags")).isEqualTo("[ 1 ]");
        assertThat(result.get("wrapper")).isNull();

        final var next = BsonDocument.parse("{\"name\":\"blue\",\"text\":{},\"tags\":\"red\"}");
        assertThat(mapping.inputJsonPaths(next)).containsExactlyInAnyOrder("/name", "/text");
    }

    @ParameterizedTest
    @EnumSource(JsonOutputMode.class)
    @FixFor("debezium/dbz#3019")
    void shouldKeepStringMappingWorkingWhenFieldChangesType(JsonOutputMode mode) {
        final var mapping = new MongoDocumentMapping("shop.orders", """
                {"tags":{"path":"/tags","type":"string"},"first":{"path":"/tags/0","type":"string"}}
                """, mode, UnsupportedSourceTypeHandlingMode.JSON);
        final boolean input = mode == JsonOutputMode.INPUT;
        assertThat(convert(mapping, "{\"tags\":\"red\"}").getString("tags")).isEqualTo("red");
        final var array = convert(mapping, "{\"tags\":[\"red\",{\"$numberLong\":\"2\"}]}");
        assertThat(array.getString("tags")).isEqualTo(input ? "[\"red\",{\"$numberLong\":\"2\"}]" : "[\"red\", {\"$numberLong\": \"2\"}]");
        assertThat(array.getString("first")).isEqualTo("red");
        final var nested = convert(mapping, "{\"tags\":[[1],{\"color\":\"red\"}]}");
        assertThat(nested.getString("tags")).isEqualTo(input ? "[[1],{\"color\":\"red\"}]" : "[[{\"$numberInt\": \"1\"}], {\"color\": \"red\"}]");
        assertThat(nested.getString("first")).isEqualTo(input ? "[1]" : "[{\"$numberInt\": \"1\"}]");
        final var document = convert(mapping, "{\"tags\":{\"color\":\"red\"}}");
        assertThat(document.getString("tags")).isEqualTo(input ? "{\"color\":\"red\"}" : "{\"color\": \"red\"}");
        assertThat(document.get("first")).isNull();
        assertThat(convert(mapping, "{\"tags\":[]}").getString("tags")).isEqualTo("[]");
        assertThat(convert(mapping, "{\"tags\":{}}").getString("tags")).isEqualTo("{}");
        assertThat(convert(mapping, "{\"tags\":null}").get("tags")).isNull();
        assertThat(convert(mapping, "{}").get("tags")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldNotApplyStringJsonFallbackToOtherTypes() {
        for (String type : List.of("io.debezium.data.Uuid", "io.debezium.time.ZonedTimestamp", "int64", "bytes")) {
            final var mapping = new MongoDocumentMapping("shop.orders", "{\"selected\":{\"path\":\"/v\",\"type\":\"" + type + "\"}}",
                    JsonOutputMode.CANONICAL, UnsupportedSourceTypeHandlingMode.JSON);
            assertThatThrownBy(() -> convert(mapping, "{\"v\":[1]}")).as(type)
                    .isInstanceOf(DataException.class)
                    .hasMessageContaining("selected");
        }
    }

    @ParameterizedTest
    @EnumSource(JsonOutputMode.class)
    @FixFor("debezium/dbz#3019")
    void shouldPreferFieldHandlingModeOverTransformationSetting(JsonOutputMode outputMode) {
        final var definition = """
                {"inherited":{"path":"/v","type":"string"},
                 "strict":{"path":"/v","type":"string","unsupported.source.type.handling.mode":"fail"},
                 "lenient":{"path":"/v","type":"string","unsupported.source.type.handling.mode":"json"}}
                """;
        final var array = "{\"v\":[1]}";
        for (UnsupportedSourceTypeHandlingMode global : UnsupportedSourceTypeHandlingMode.values()) {
            final var mapping = new MongoDocumentMapping("shop.orders", definition, outputMode, global);
            // Supported values are the same whichever mode a field uses.
            final var scalar = convert(mapping, "{\"v\":\"red\"}");
            assertThat(List.of(scalar.getString("inherited"), scalar.getString("strict"), scalar.getString("lenient"))).containsOnly("red");
            // The strict field fails first, so a mapping without it shows the other fields.
            assertThatThrownBy(() -> convert(mapping, array)).as(global.getValue())
                    .isInstanceOf(DataException.class)
                    .hasMessageContaining(global == UnsupportedSourceTypeHandlingMode.JSON ? "'strict'" : "'inherited'");
            assertThat(mapping.schema().field("lenient").schema()).isEqualTo(Schema.OPTIONAL_STRING_SCHEMA);
        }
        final var lenientOnly = new MongoDocumentMapping("shop.orders", """
                {"lenient":{"path":"/v","type":"string","unsupported.source.type.handling.mode":"json"},
                 "json":{"path":"/v","type":"io.debezium.data.Json"}}
                """, outputMode, UnsupportedSourceTypeHandlingMode.FAIL);
        final var result = convert(lenientOnly, array);
        assertThat(result.getString("lenient")).isEqualTo(outputMode == JsonOutputMode.INPUT ? "[1]" : "[{\"$numberInt\": \"1\"}]");
        assertThat(result.getString("lenient")).isEqualTo(result.getString("json"));
        final var strictOnly = new MongoDocumentMapping("shop.orders", """
                {"strict":{"path":"/v","type":"string","unsupported.source.type.handling.mode":"fail"}}
                """, outputMode, UnsupportedSourceTypeHandlingMode.JSON);
        assertThatThrownBy(() -> convert(strictOnly, array)).isInstanceOf(DataException.class).hasMessageContaining("'strict'");
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldAcceptFieldHandlingModeValues() {
        for (String mode : List.of("fail", "json", "FAIL", "JSON", " json ")) {
            assertThatCode(() -> new MongoDocumentMapping("shop.orders",
                    "{\"selected\":{\"path\":\"/v\",\"type\":\"string\",\"unsupported.source.type.handling.mode\":\"" + mode + "\"}}"))
                    .as(mode).doesNotThrowAnyException();
        }
        // The fail mode is the behavior of every type, so any field can state it.
        for (String type : List.of("int64", "bytes", "io.debezium.data.Json", "io.debezium.data.Uuid", "io.debezium.time.ZonedTimestamp")) {
            final var mapping = new MongoDocumentMapping("shop.orders",
                    "{\"selected\":{\"path\":\"/v\",\"type\":\"" + type + "\",\"unsupported.source.type.handling.mode\":\"fail\"}}",
                    JsonOutputMode.CANONICAL, UnsupportedSourceTypeHandlingMode.JSON);
            assertThat(mapping.schema().field("selected")).as(type).isNotNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldRejectInvalidFieldHandlingModes() {
        for (String mode : List.of("\"\"", "\"typo\"", "\"null\"", "null", "true", "1", "[\"json\"]", "{}")) {
            assertThatThrownBy(() -> new MongoDocumentMapping("shop.orders",
                    "{\"selected\":{\"path\":\"/v\",\"type\":\"string\",\"unsupported.source.type.handling.mode\":" + mode + "}}"))
                    .as(mode)
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("selected")
                    .hasMessageContaining("unsupported.source.type.handling.mode");
        }
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldRejectFieldJsonHandlingModeForOtherTypes() {
        for (String type : List.of("int8", "int64", "float64", "boolean", "bytes", "io.debezium.data.Json", "io.debezium.data.Uuid",
                "io.debezium.time.ZonedTimestamp", "io.debezium.time.ZonedTime", "io.debezium.time.Timestamp")) {
            for (UnsupportedSourceTypeHandlingMode global : UnsupportedSourceTypeHandlingMode.values()) {
                assertThatThrownBy(() -> new MongoDocumentMapping("shop.orders",
                        "{\"selected\":{\"path\":\"/v\",\"type\":\"" + type + "\",\"unsupported.source.type.handling.mode\":\"json\"}}",
                        JsonOutputMode.INPUT, global))
                        .as(type)
                        .isInstanceOf(ConfigException.class)
                        .hasMessageContaining("selected")
                        .hasMessageContaining("unsupported.source.type.handling.mode");
            }
        }
    }

    private static Struct convert(MongoDocumentMapping mapping, String json) {
        final var result = mapping.convert(BsonDocument.parse(json), json);
        result.validate();
        return result;
    }
}
