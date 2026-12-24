/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.transforms;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;

/**
 * Unit test for {@link MongoToRelationalMapper}.
 *
 * @author Divyansh Agrawal
 */
public class MongoToRelationalMapperTest {

    private MongoToRelationalMapper<SourceRecord> transformation;

    @BeforeEach
    void setup() {
        transformation = new MongoToRelationalMapper<>();
        transformation.configure(new java.util.HashMap<>());
    }

    @AfterEach
    void closeSmt() {
        transformation.close();
    }

    @Test
    @FixFor("debezium/dbz#1715")
    void shouldExposeJsonOutputModeBeforeConfigurationAndAfterReconfiguration() {
        try (var mapper = new MongoToRelationalMapper<SourceRecord>()) {
            final var option = mapper.config().configKeys().get("json.output.mode");
            assertThat(option.type).isEqualTo(ConfigDef.Type.STRING);
            assertThat(option.defaultValue).isEqualTo("input");
            assertThat(option.importance).isEqualTo(ConfigDef.Importance.MEDIUM);
            assertThat(mapper.getConfigFields().asArray()).extracting(io.debezium.config.Field::name).contains("json.output.mode");

            mapper.configure(Map.of("json.output.mode", "canonical", "schema.mapping.shop.orders", """
                    {"document_json":{"path":"","type":"io.debezium.data.Json"}}
                    """));
            assertThat(mapper.config().configKeys()).containsKeys("json.output.mode", "schema.mapping.shop.orders");
            mapper.configure(Map.of());
            assertThat(mapper.config().configKeys()).containsOnlyKeys("json.output.mode", "unsupported.source.type.handling.mode");
            assertThat(mapper.config().configKeys().get("json.output.mode").defaultValue).isEqualTo("input");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", " ", "legacy", "extended", "relaxed", "typo" })
    @FixFor("debezium/dbz#1715")
    void shouldRejectInvalidJsonOutputModes(String mode) {
        assertThatThrownBy(() -> transformation.configure(Map.of("json.output.mode", mode)))
                .isInstanceOf(ConfigException.class).hasMessageContaining("json.output.mode");
    }

    @ParameterizedTest
    @ValueSource(strings = { "input", "canonical", "INPUT", "CANONICAL", " input ", " canonical " })
    @FixFor("debezium/dbz#1715")
    void shouldAcceptJsonOutputModes(String mode) {
        transformation.configure(Map.of("json.output.mode", mode));
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldExposeUnsupportedSourceTypeHandlingMode() {
        try (var mapper = new MongoToRelationalMapper<SourceRecord>()) {
            final var option = mapper.config().configKeys().get("unsupported.source.type.handling.mode");
            assertThat(option.type).isEqualTo(ConfigDef.Type.STRING);
            assertThat(option.defaultValue).isEqualTo("fail");
            assertThat(option.importance).isEqualTo(ConfigDef.Importance.MEDIUM);
            assertThat(mapper.getConfigFields().asArray()).extracting(io.debezium.config.Field::name).contains("unsupported.source.type.handling.mode");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", " ", "array", "typo" })
    @FixFor("debezium/dbz#3019")
    void shouldRejectInvalidUnsupportedSourceTypeHandlingModes(String mode) {
        assertThatThrownBy(() -> transformation.configure(Map.of("unsupported.source.type.handling.mode", mode)))
                .isInstanceOf(ConfigException.class).hasMessageContaining("unsupported.source.type.handling.mode");
    }

    @ParameterizedTest
    @ValueSource(strings = { "fail", "json", "FAIL", "JSON", " fail ", " json " })
    @FixFor("debezium/dbz#3019")
    void shouldAcceptUnsupportedSourceTypeHandlingModes(String mode) {
        transformation.configure(Map.of("unsupported.source.type.handling.mode", mode));
    }

    @Test
    @FixFor("debezium/dbz#3019")
    void shouldValidateFieldHandlingModeWhenConfigured() {
        transformation.configure(Map.of("schema.mapping.db.collection", """
                {"tags":{"path":"/tags","type":"string","unsupported.source.type.handling.mode":"json"}}
                """));
        assertThatThrownBy(() -> transformation.configure(Map.of("unsupported.source.type.handling.mode", "json",
                "schema.mapping.db.collection", """
                        {"_id":{"path":"/_id","type":"int32","unsupported.source.type.handling.mode":"json"}}
                        """)))
                .isInstanceOf(ConfigException.class).hasMessageContaining("_id");
    }

    @Test
    @FixFor("debezium/dbz#3019")
    public void shouldWriteUnsupportedStringValuesAsJsonWhenConfigured() {
        transformation.configure(Map.of("json.output.mode", "canonical", "unsupported.source.type.handling.mode", "json",
                "schema.mapping.db.collection", """
                        {"_id":{"path":"/_id","type":"int32"},"tags":{"path":"/tags","type":"string"}}
                        """));

        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();
        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, "{\"_id\": 1, \"tags\": \"red\"}");
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"tags\": [\"red\", 2]}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord transformed = transformation.apply(
                new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue));

        Struct val = (Struct) transformed.value();
        assertThat(val.getStruct(Envelope.FieldName.BEFORE).getString("tags")).isEqualTo("red");
        assertThat(val.getStruct(Envelope.FieldName.AFTER).getString("tags")).isEqualTo("[\"red\", {\"$numberInt\": \"2\"}]");
        assertThat(val.getStruct(Envelope.FieldName.AFTER).schema().field("tags").schema()).isEqualTo(Schema.OPTIONAL_STRING_SCHEMA);
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldPassHeartbeatMessages() {
        // Heartbeat messages sent by Debezium don't have standard MongoDB envelope shapes.
        // The SMT must be smart enough to detect this and seamlessly pass them through without crashing.

        Schema valueSchema = SchemaBuilder.struct()
                .name("io.debezium.connector.common.Heartbeat")
                .field(AbstractSourceInfo.TIMESTAMP_KEY, Schema.INT64_SCHEMA)
                .build();

        Struct value = new Struct(valueSchema).put(AbstractSourceInfo.TIMESTAMP_KEY, 1565787098802L);

        Schema keySchema = SchemaBuilder.struct()
                .name("io.debezium.connector.common.ServerNameKey")
                .field("serverName", Schema.STRING_SCHEMA)
                .build();

        Struct key = new Struct(keySchema).put("serverName", "op.with.heartbeat");

        final SourceRecord eventRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "op.with.heartbeat",
                keySchema,
                key,
                valueSchema,
                value);

        // Act: Apply the Transformation
        SourceRecord transformed = transformation.apply(eventRecord);

        // Assert: It should return the exact same, completely untouched record reference
        assertThat(transformed).isSameAs(eventRecord);
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertBsonStringsToStructs() {
        // GIVEN: A raw, unmodified Debezium MongoDB SourceRecord

        // 1. Build a mock "Envelope" schema. Notice how 'before' and 'after' are merely OPTIONAL_STRING_SCHEMA.
        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        // 2. Mock the actual event. The documents are stringified JSON format emitted by the MongoDB connector.
        // Note: The 'after' state contains a new "age" field not present in the 'before' state.
        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, "{\"_id\": 1, \"name\": \"old_name\"}");
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"name\": \"new_name\", \"age\": 30}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(
                new HashMap<>(), new HashMap<>(),
                "server.db.collection",
                null, null,
                recordSchema, recordValue);

        // When: The SMT processes the MongoDB record
        SourceRecord transformed = transformation.apply(record);

        // Then: The output should be a normalized, relational-style record

        Struct transformedValue = (Struct) transformed.value();
        Schema transformedSchema = transformed.valueSchema();

        // 1. Standard metadata (timestamps, operation types) should be perfectly preserved
        assertThat(transformedValue.getString(Envelope.FieldName.OPERATION)).isEqualTo(Envelope.Operation.UPDATE.code());
        assertThat(transformedValue.getInt64(Envelope.FieldName.TIMESTAMP)).isEqualTo(123456789L);

        // 2. The 'after' field should now be a real Struct with strong typing, NOT a JSON string
        Struct afterStruct = transformedValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(afterStruct).isNotNull();
        assertThat(afterStruct.getInt32("_id")).isEqualTo(1);
        assertThat(afterStruct.getString("name")).isEqualTo("new_name");
        assertThat(afterStruct.getInt32("age")).isEqualTo(30);

        // 3. The 'before' field should also be a Struct, sharing the EXACT SAME schema as 'after'
        Struct beforeStruct = transformedValue.getStruct(Envelope.FieldName.BEFORE);
        assertThat(beforeStruct).isNotNull();
        assertThat(beforeStruct.getInt32("_id")).isEqualTo(1);
        assertThat(beforeStruct.getString("name")).isEqualTo("old_name");

        // 4. Missing Field Injection Check:
        // Because the unified schema inferred that 'age' exists (from the 'after' doc),
        // the SMT must inject a null value for 'age' in the 'before' doc rather than crashing.
        assertThat(beforeStruct.get("age")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertCreateOperation() {
        // GIVEN: A 'Create' (op=c) record where 'before' is null
        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, null);
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"name\": \"new_item\"}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.CREATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN
        Struct val = (Struct) transformed.value();
        assertThat(val.getStruct(Envelope.FieldName.BEFORE)).isNull();
        assertThat(val.getStruct(Envelope.FieldName.AFTER).getString("name")).isEqualTo("new_item");
        assertThat(val.getString(Envelope.FieldName.OPERATION)).isEqualTo(Envelope.Operation.CREATE.code());
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertDeleteOperation() {
        // GIVEN: A 'Delete' (op=d) record where 'after' is null
        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, "{\"_id\": 1, \"name\": \"deleted_item\"}");
        recordValue.put(Envelope.FieldName.AFTER, null);
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.DELETE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN
        Struct val = (Struct) transformed.value();
        assertThat(val.getStruct(Envelope.FieldName.AFTER)).isNull();
        assertThat(val.getStruct(Envelope.FieldName.BEFORE).getString("name")).isEqualTo("deleted_item");
        assertThat(val.getString(Envelope.FieldName.OPERATION)).isEqualTo(Envelope.Operation.DELETE.code());
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertUpdateWithoutPreImage() {
        // GIVEN: An 'Update' (op=u) where 'before' is null (happens in some capture modes)
        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, null);
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"status\": \"updated\"}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN
        Struct val = (Struct) transformed.value();
        assertThat(val.getStruct(Envelope.FieldName.BEFORE)).isNull();
        assertThat(val.getStruct(Envelope.FieldName.AFTER).getString("status")).isEqualTo("updated");
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldApplyStaticSchemaMapping() {
        // GIVEN: Configuration with a strict per-collection schema mapping
        java.util.Map<String, String> configs = new HashMap<>();
        configs.put("schema.mapping.db.collection", """
                {"_id":{"path":"/_id","type":"int32"},"priority":{"path":"/priority","type":"int32"}}
                """);
        transformation.configure(configs);

        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        // The document has 'extra_field' but the mapping doesn't.
        // Also it is missing 'priority' which the mapping DOES have.
        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"extra_field\": \"ignored\"}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.CREATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN
        Struct val = (Struct) transformed.value();
        Struct after = val.getStruct(Envelope.FieldName.AFTER);

        assertThat(after.schema().fields()).hasSize(2);
        assertThat(after.getInt32("_id")).isEqualTo(1);
        assertThat(after.get("priority")).isNull(); // Injected null because of mapping
        assertThat(after.schema().field("extra_field")).isNull(); // Dropped because not in mapping
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldRetainRemovedFieldsAsNullWithInferredSchema() {
        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, "{\"_id\": 1, \"priority\": 42}");
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN
        Struct val = (Struct) transformed.value();
        Struct after = val.getStruct(Envelope.FieldName.AFTER);

        assertThat(after.getInt32("_id")).isEqualTo(1);
        assertThat(after.get("priority")).isNull();
        assertThat(after.schema().field("priority").schema()).isEqualTo(Schema.OPTIONAL_INT32_SCHEMA);
        assertThat(val.getStruct(Envelope.FieldName.BEFORE).schema()).isSameAs(after.schema());
        assertThat(val.getStruct(Envelope.FieldName.BEFORE).getInt32("priority")).isEqualTo(42);
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertReadOperation() {
        // GIVEN: A 'Read' (op=r) record emitted during a snapshot.
        // Snapshot events look like creates — 'before' is always null and 'after' contains the document.
        // This verifies the SMT handles the 'r' operation code correctly.

        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, null);
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"name\": \"snapshot_item\", \"active\": true}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.READ.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN: The SMT should treat 'r' just like 'c' — no 'before', valid 'after' Struct
        Struct val = (Struct) transformed.value();
        assertThat(val.getStruct(Envelope.FieldName.BEFORE)).isNull();
        assertThat(val.getStruct(Envelope.FieldName.AFTER)).isNotNull();
        assertThat(val.getStruct(Envelope.FieldName.AFTER).getString("name")).isEqualTo("snapshot_item");
        assertThat(val.getStruct(Envelope.FieldName.AFTER).getBoolean("active")).isTrue();
        assertThat(val.getString(Envelope.FieldName.OPERATION)).isEqualTo(Envelope.Operation.READ.code());
    }

    @Test
    @FixFor("debezium/dbz#1715")
    public void shouldConvertUpdateWithFullPreImage() {
        // GIVEN: An 'Update' (op=u) where BOTH 'before' and 'after' are present.
        // This happens when the capture mode is 'change_streams_update_full_with_pre_image',
        // which tells MongoDB to include the full document state before the change.

        Schema sourceSchema = SchemaBuilder.struct().name("io.debezium.connector.mongo.Source")
                .field("db", Schema.STRING_SCHEMA).field("collection", Schema.STRING_SCHEMA).build();
        Schema recordSchema = SchemaBuilder.struct().name("server.db.collection.Envelope")
                .field(Envelope.FieldName.BEFORE, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.AFTER, Schema.OPTIONAL_STRING_SCHEMA)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                .build();

        Struct recordValue = new Struct(recordSchema);
        recordValue.put(Envelope.FieldName.BEFORE, "{\"_id\": 1, \"status\": \"pending\"}");
        recordValue.put(Envelope.FieldName.AFTER, "{\"_id\": 1, \"status\": \"complete\"}");
        recordValue.put(Envelope.FieldName.SOURCE, new Struct(sourceSchema).put("db", "db").put("collection", "collection"));
        recordValue.put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());
        recordValue.put(Envelope.FieldName.TIMESTAMP, 123456789L);

        SourceRecord record = new SourceRecord(new HashMap<>(), new HashMap<>(), "server.db.collection", null, null, recordSchema, recordValue);

        // WHEN
        SourceRecord transformed = transformation.apply(record);

        // THEN: Both 'before' and 'after' should be valid Structs sharing the same schema
        Struct val = (Struct) transformed.value();
        Struct before = val.getStruct(Envelope.FieldName.BEFORE);
        Struct after = val.getStruct(Envelope.FieldName.AFTER);

        assertThat(before).isNotNull();
        assertThat(after).isNotNull();
        assertThat(before.getString("status")).isEqualTo("pending");
        assertThat(after.getString("status")).isEqualTo("complete");

        // Both payloads must share the exact same schema reference
        assertThat(before.schema()).isSameAs(after.schema());
    }

}
