/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.transforms;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.transforms.util.Requirements;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.mongodb.Module;
import io.debezium.data.Envelope;
import io.debezium.data.SchemaUtil;
import io.debezium.metadata.ConfigDescriptor;
import io.debezium.transforms.SmtManager;

/**
 * Converts MongoDB CDC events to relational-style format where 'before' and 'after'
 * fields are nested Struct objects instead of JSON strings. This enables MongoDB events
 * to be processed by relational SMTs like ExtractChangedRecordState.
 *
 * @param <R> the subtype of {@link ConnectRecord} on which this transformation will operate
 * @author Divyansh Agrawal
 */
public class MongoToRelationalMapper<R extends ConnectRecord<R>> implements Transformation<R>, Versioned, ConfigDescriptor {

    public enum JsonOutputMode implements EnumeratedValue {
        INPUT("input"),
        CANONICAL("canonical");

        private final String value;

        JsonOutputMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    public enum UnsupportedSourceTypeHandlingMode implements EnumeratedValue {
        FAIL("fail"),
        JSON("json");

        private final String value;

        UnsupportedSourceTypeHandlingMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(MongoToRelationalMapper.class);

    private static final String SCHEMA_MAPPING_PREFIX = "schema.mapping.";

    private static final Field JSON_OUTPUT_MODE = Field.create("json.output.mode")
            .withDisplayName("JSON output mode")
            .withEnum(JsonOutputMode.class, JsonOutputMode.INPUT)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("How collection mappings serialize io.debezium.data.Json fields. "
                    + "'input' (the default) preserves the incoming JSON representation. "
                    + "'canonical' serializes all mapped JSON values, including the whole document, as canonical Extended JSON.");

    private static final Field UNSUPPORTED_SOURCE_TYPE_HANDLING_MODE = Field.create("unsupported.source.type.handling.mode")
            .withDisplayName("Unsupported source type handling mode")
            .withEnum(UnsupportedSourceTypeHandlingMode.class, UnsupportedSourceTypeHandlingMode.FAIL)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("How collection mappings convert BSON values that the mapped type does not support. "
                    + "'fail' (the default) raises a conversion error. "
                    + "'json' applies to fields mapped to the string type: it writes values such as arrays and documents as JSON text "
                    + "in the representation selected by json.output.mode and keeps the plain string schema. Other types still fail. "
                    + "A mapping field can override this setting with its own unsupported.source.type.handling.mode option.");

    private static final Field.Set CONFIG_FIELDS = Field.setOf(JSON_OUTPUT_MODE, UNSUPPORTED_SOURCE_TYPE_HANDLING_MODE);

    private Field.Set configFields = CONFIG_FIELDS;

    private SmtManager<R> smtManager;
    private MongoDataConverter converter;
    private final Map<String, MongoDocumentMapping> customSchemaMap = new HashMap<>();

    @Override
    public void configure(final Map<String, ?> configs) {
        final var config = Configuration.from(configs);
        this.smtManager = new SmtManager<>(config);
        smtManager.validate(config, CONFIG_FIELDS);
        final var jsonOutputMode = EnumeratedValue.parse(JsonOutputMode.class, config.getString(JSON_OUTPUT_MODE));
        final var unsupportedSourceTypeHandlingMode = EnumeratedValue.parse(UnsupportedSourceTypeHandlingMode.class,
                config.getString(UNSUPPORTED_SOURCE_TYPE_HANDLING_MODE));

        customSchemaMap.clear();
        configFields = CONFIG_FIELDS;
        for (Map.Entry<String, ?> entry : configs.entrySet()) {
            if (entry.getKey().startsWith(SCHEMA_MAPPING_PREFIX)) {
                final String namespace = entry.getKey().substring(SCHEMA_MAPPING_PREFIX.length());
                final int separator = namespace.indexOf('.');
                if (separator <= 0 || separator == namespace.length() - 1 || !namespace.equals(namespace.trim())) {
                    throw new ConfigException("Schema mapping keys must identify a database and collection: " + entry.getKey());
                }
                if (!(entry.getValue() instanceof String json)) {
                    throw new ConfigException("Schema mapping values must be JSON strings: " + entry.getKey());
                }
                customSchemaMap.put(namespace, new MongoDocumentMapping(namespace, json, jsonOutputMode, unsupportedSourceTypeHandlingMode));
                configFields = configFields.with(Field.create(entry.getKey())
                        .withType(ConfigDef.Type.STRING)
                        .withImportance(ConfigDef.Importance.HIGH)
                        .withDescription("JSON object mapping output fields to BSON document JSON Pointers and Connect types"));
            }
        }

        // Initialize the MongoDB data converter
        // Using ARRAY encoding to handle nested BSON arrays consistently
        converter = new MongoDataConverter(ExtractNewDocumentState.ArrayEncoding.ARRAY);

        LOGGER.info("MongoToRelationalMapper initialized with {} collection mappings", customSchemaMap.size());
    }

    @Override
    public R apply(R record) {
        if (record == null || record.value() == null || !smtManager.isValidEnvelope(record)) {
            return record;
        }
        final var value = Requirements.requireStruct(record.value(), "MongoDB envelope");
        for (String field : List.of(Envelope.FieldName.BEFORE, Envelope.FieldName.AFTER)) {
            if (value.schema().field(field) == null || value.schema().field(field).schema().type() != Schema.Type.STRING) {
                return record;
            }
        }
        final String beforeJson = value.getString(Envelope.FieldName.BEFORE);
        final String afterJson = value.getString(Envelope.FieldName.AFTER);
        final var operation = Envelope.Operation.forCode(value.getString(Envelope.FieldName.OPERATION));
        if (afterJson == null && (operation == Envelope.Operation.UPDATE || operation == Envelope.Operation.CREATE || operation == Envelope.Operation.READ)) {
            throw new DataException("MongoToRelationalMapper requires a full after document for create, snapshot, and update events. "
                    + "For streaming updates, configure capture.mode.post.image as lookup, post_image, "
                    + "or post_image_required, and ensure that the document image is available.");
        }
        final var beforeDoc = beforeJson != null ? BsonDocument.parse(beforeJson) : null;
        final var afterDoc = afterJson != null ? BsonDocument.parse(afterJson) : null;
        final var mapping = mappingFor(value);
        final var payloadSchema = mapping != null ? mapping.schema() : getOrInferPayloadSchema(record, beforeDoc, afterDoc);
        final var before = mapping != null ? mapping.convert(beforeDoc, beforeJson) : convertToStruct(beforeDoc, payloadSchema);
        final var after = mapping != null ? mapping.convert(afterDoc, afterJson) : convertToStruct(afterDoc, payloadSchema);
        final var envelopeSchema = buildEnvelopeSchema(payloadSchema, value.schema());
        final var envelope = new Struct(envelopeSchema);
        // Copy every envelope field so custom metadata and future additions survive the transformation.
        for (org.apache.kafka.connect.data.Field field : value.schema().fields()) {
            envelope.put(field.name(), switch (field.name()) {
                case Envelope.FieldName.BEFORE -> before;
                case Envelope.FieldName.AFTER -> after;
                default -> value.getWithoutDefault(field.name());
            });
        }
        return record.newRecord(record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
                envelopeSchema, envelope, record.timestamp(), record.headers());
    }

    private MongoDocumentMapping mappingFor(Struct envelope) {
        if (customSchemaMap.isEmpty()) {
            return null;
        }
        final var source = envelope.schema().field(Envelope.FieldName.SOURCE) == null
                ? null
                : envelope.getStruct(Envelope.FieldName.SOURCE);
        if (source == null || source.schema().field("db") == null || source.schema().field("collection") == null
                || source.getString("db") == null || source.getString("collection") == null) {
            throw new DataException("Collection schema mappings require source.db and source.collection metadata");
        }
        return customSchemaMap.get(source.getString("db") + "." + source.getString("collection"));
    }

    /**
     * Determines the schema for the 'before' and 'after' fields.
     * Use custom mapping if available, otherwise infer it from the documents.
     */
    private Schema getOrInferPayloadSchema(R record, BsonDocument beforeDoc, BsonDocument afterDoc) {
        // Infer schema from the combined field set of before/after
        String schemaName = record.valueSchema().name();
        if (Envelope.isEnvelopeSchema(schemaName)) {
            schemaName = schemaName.substring(0, schemaName.length() - Envelope.SCHEMA_NAME_SUFFIX.length());
        }

        final var mergedSample = mergeSchemaSamples(schemaSample(beforeDoc, ""), schemaSample(afterDoc, ""), "");
        final var mergedDoc = mergedSample != null ? mergedSample.asDocument() : new BsonDocument();

        // Use MongoDataConverter to derive the schema from the merged document
        Map<String, Map<Object, BsonType>> parsedMap = converter.parseBsonDocument(mergedDoc);
        SchemaBuilder builder = SchemaBuilder.struct().name(schemaName).optional();
        converter.buildSchema(parsedMap, builder);

        return builder.build();
    }

    /**
     * Builds a sample used only for schema inference. Array elements share one recursively
     * merged sample, so fields from any element in either image contribute to the schema.
     * The original documents are still used when converting values.
     */
    private BsonValue schemaSample(BsonValue value, String path) {
        if (value != null && (value.getBsonType() == BsonType.UNDEFINED || value.getBsonType() == BsonType.DB_POINTER)) {
            throw new DataException("Cannot infer a MongoDB schema at '" + path + "': unsupported BSON type " + value.getBsonType()
                    + ". Configure schema.mapping.<database>.<collection> to select compatible fields or retain the value as io.debezium.data.Json.");
        }
        if (value != null && value.isJavaScriptWithScope()) {
            // Scoped JavaScript is a scalar BSON value, but its scope can contain unsupported values.
            schemaSample(value.asJavaScriptWithScope().getScope(), fieldPath(path, "$scope"));
        }
        if (value != null && value.isDocument()) {
            final var sample = new BsonDocument();
            for (Map.Entry<String, BsonValue> entry : value.asDocument().entrySet()) {
                sample.put(entry.getKey(), schemaSample(entry.getValue(), fieldPath(path, entry.getKey())));
            }
            return sample;
        }
        if (value != null && value.isArray()) {
            BsonValue elementSample = null;
            final var array = value.asArray();
            for (int i = 0; i < array.size(); i++) {
                final var elementPath = path + "/" + i;
                elementSample = mergeSchemaSamples(elementSample, schemaSample(array.get(i), elementPath), elementPath);
            }
            return elementSample != null ? new BsonArray(List.of(elementSample)) : new BsonArray();
        }
        return value;
    }

    private BsonValue mergeSchemaSamples(BsonValue before, BsonValue after, String path) {
        if (before == null || before.isNull()) {
            return after != null ? after : before;
        }
        if (after == null || after.isNull()) {
            return before;
        }
        if (before.isDocument() && after.isDocument()) {
            final var merged = new BsonDocument();
            merged.putAll(before.asDocument());
            for (Map.Entry<String, BsonValue> entry : after.asDocument().entrySet()) {
                merged.put(entry.getKey(), mergeSchemaSamples(merged.get(entry.getKey()), entry.getValue(), fieldPath(path, entry.getKey())));
            }
            return merged;
        }
        if (before.isArray() && after.isArray()) {
            if (before.asArray().isEmpty()) {
                return after;
            }
            if (after.asArray().isEmpty()) {
                return before;
            }
            return new BsonArray(List.of(mergeSchemaSamples(before.asArray().get(0), after.asArray().get(0), path + "/0")));
        }
        if (before.getBsonType() != after.getBsonType()
                && (before.isDocument() || after.isDocument() || before.isArray() || after.isArray()
                        || !Objects.equals(inferredValueSchema(before), inferredValueSchema(after)))) {
            throw new DataException("Cannot infer a common MongoDB schema at '" + path + "': " + before.getBsonType() + " and " + after.getBsonType()
                    + ". Configure schema.mapping.<database>.<collection> to select compatible fields or retain the value as io.debezium.data.Json.");
        }
        return after;
    }

    private Schema inferredValueSchema(BsonValue value) {
        final var builder = SchemaBuilder.struct().name("MongoToRelationalMapper.InferredValue");
        converter.schema("value", Map.entry(value, value.getBsonType()), builder);
        return builder.field("value") != null ? builder.field("value").schema() : null;
    }

    private static String fieldPath(String parent, String field) {
        return parent + "/" + field.replace("~", "~0").replace("/", "~1");
    }

    /**
     * Translates a BSON document into a Connect Struct using the target schema.
     */
    private Struct convertToStruct(BsonDocument doc, Schema schema) {
        if (doc == null || schema == null) {
            return null;
        }

        Struct struct = new Struct(schema);

        // Unassigned optional Struct fields already have a null value.
        for (Map.Entry<String, BsonValue> entry : doc.entrySet()) {
            if (schema.field(entry.getKey()) != null) {
                converter.buildStruct(entry, schema, struct);
            }
        }

        return struct;
    }

    /**
     * Constructs a relational-style envelope schema by replacing 'before' and 'after'
     * string fields with nested struct fields.
     */
    private Schema buildEnvelopeSchema(Schema payloadSchema, Schema originalEnvelopeSchema) {
        SchemaBuilder builder = SchemaUtil.copySchemaBasics(originalEnvelopeSchema);

        for (org.apache.kafka.connect.data.Field field : originalEnvelopeSchema.fields()) {
            if (Envelope.FieldName.BEFORE.equals(field.name()) || Envelope.FieldName.AFTER.equals(field.name())) {
                // Swap string schema with our nested struct schema
                builder.field(field.name(), payloadSchema);
            }
            else {
                // Keep all other fields (source, op, ts_ms, etc.) the same
                builder.field(field.name(), field.schema());
            }
        }

        return builder.build();
    }

    @Override
    public Field.Set getConfigFields() {
        return configFields;
    }

    @Override
    public ConfigDef config() {
        final ConfigDef config = new ConfigDef();
        Field.group(config, null, configFields.asArray());
        return config;
    }

    @Override
    public void close() {
        // No persistent resources to release
    }

    @Override
    public String version() {
        return Module.version();
    }
}
