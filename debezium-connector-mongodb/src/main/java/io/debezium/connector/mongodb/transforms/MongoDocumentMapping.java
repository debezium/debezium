/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.transforms;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.bson.BsonDocument;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.EnumeratedValue;
import io.debezium.connector.mongodb.transforms.MongoToRelationalMapper.JsonOutputMode;
import io.debezium.connector.mongodb.transforms.MongoToRelationalMapper.UnsupportedSourceTypeHandlingMode;
import io.debezium.data.Json;
import io.debezium.schema.SchemaNameAdjuster;

/**
 * A fixed projection for one MongoDB collection. Unselected values never reach the type converter.
 */
final class MongoDocumentMapping {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String HANDLING_MODE_OPTION = "unsupported.source.type.handling.mode";
    private static final Set<String> OPTIONS = Set.of("path", "type", "scale", "precision", "length", HANDLING_MODE_OPTION);

    private record MappingField(String name, MongoDocumentPath path, Schema schema, boolean stringJsonFallback) {
    }

    private final List<MappingField> fields;
    private final Schema schema;
    private final JsonOutputMode jsonOutputMode;
    private final Set<String> jsonPaths;
    private final List<MongoDocumentPath> fallbackPaths;

    MongoDocumentMapping(String namespace, String json) {
        this(namespace, json, JsonOutputMode.INPUT);
    }

    MongoDocumentMapping(String namespace, String json, JsonOutputMode jsonOutputMode) {
        this(namespace, json, jsonOutputMode, UnsupportedSourceTypeHandlingMode.FAIL);
    }

    MongoDocumentMapping(String namespace, String json, JsonOutputMode jsonOutputMode,
                         UnsupportedSourceTypeHandlingMode unsupportedSourceTypeHandlingMode) {
        this.jsonOutputMode = jsonOutputMode;
        final JsonNode mapping;
        try {
            mapping = MAPPER.readTree(json);
        }
        catch (JsonProcessingException e) {
            final var location = e.getLocation();
            final var position = location == null ? "" : " at line " + location.getLineNr() + ", column " + location.getColumnNr();
            throw new ConfigException("Schema mapping for " + namespace + " must be valid JSON without duplicate fields or trailing content: "
                    + e.getOriginalMessage() + position);
        }
        if (mapping == null || !mapping.isObject() || mapping.isEmpty()) {
            throw new ConfigException("Schema mapping for " + namespace + " must be a non-empty JSON object");
        }
        List<MappingField> parsed = new ArrayList<>();
        final var builder = SchemaBuilder.struct().optional().name(SchemaNameAdjuster.create().adjust(namespace + ".Value"));
        mapping.fields().forEachRemaining(entry -> {
            final String name = entry.getKey();
            if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new ConfigException("Mapping output field names must match [A-Za-z_][A-Za-z0-9_]*: " + name);
            }
            final var definition = entry.getValue();
            if (!definition.isObject()) {
                throw new ConfigException("Mapping field " + name + " must be an object with path and type");
            }
            definition.fieldNames().forEachRemaining(option -> {
                if (!OPTIONS.contains(option)) {
                    throw new ConfigException("Unknown option for mapping field " + name + ": " + option);
                }
            });
            final String path = requiredText(definition, "path", name);
            final String type = requiredText(definition, "type", name);
            final var fieldSchema = MongoMappingType.schema(type, integer(definition, "scale"), integer(definition, "precision"), integer(definition, "length"));
            final var fieldMode = handlingMode(definition, name);
            if (fieldMode == UnsupportedSourceTypeHandlingMode.JSON && !isPlainString(fieldSchema)) {
                throw new ConfigException("Mapping field " + name + " cannot set " + HANDLING_MODE_OPTION + " to json: only the string type supports it");
            }
            // The field setting takes precedence; the transformation setting applies only where the type supports it.
            final var mode = fieldMode != null ? fieldMode : unsupportedSourceTypeHandlingMode;
            parsed.add(new MappingField(name, new MongoDocumentPath(path), fieldSchema,
                    mode == UnsupportedSourceTypeHandlingMode.JSON && isPlainString(fieldSchema)));
            builder.field(name, fieldSchema);
        });
        fields = List.copyOf(parsed);
        schema = builder.build();
        jsonPaths = fields.stream()
                .filter(field -> isJson(field) && !field.path().isRoot())
                .map(field -> field.path().pointer())
                .collect(Collectors.toUnmodifiableSet());
        fallbackPaths = fields.stream()
                .filter(field -> field.stringJsonFallback() && !field.path().isRoot())
                .map(MappingField::path)
                .toList();
    }

    Schema schema() {
        return schema;
    }

    Struct convert(BsonDocument document, String originalJson) {
        if (document == null) {
            return null;
        }
        final var result = new Struct(schema);
        Map<String, String> inputJson = null;
        for (MappingField field : fields) {
            try {
                final var selected = field.path().read(document);
                final Object value;
                if (selected == null || selected.isNull()) {
                    value = null;
                }
                else if (isJson(field) || (field.stringJsonFallback() && !MongoMappingType.isStringConvertible(selected))) {
                    if (jsonOutputMode == JsonOutputMode.CANONICAL) {
                        value = MongoMappingType.canonicalJson(selected);
                    }
                    else if (field.path().isRoot()) {
                        value = originalJson;
                    }
                    else {
                        if (inputJson == null) {
                            inputJson = MongoDocumentJson.extract(originalJson, inputJsonPaths(document));
                        }
                        value = inputJson.get(field.path().pointer());
                        if (value == null) {
                            throw new DataException("No incoming JSON representation for document path '" + field.path().pointer() + "'");
                        }
                    }
                }
                else {
                    value = MongoMappingType.convert(selected, field.schema());
                }
                result.put(field.name(), value);
            }
            catch (RuntimeException e) {
                throw new DataException("Cannot convert selected MongoDB field '" + field.name() + "' to "
                        + (field.schema().name() == null ? field.schema().type() : field.schema().name()), e);
            }
        }
        return result;
    }

    Set<String> inputJsonPaths(BsonDocument document) {
        if (fallbackPaths.isEmpty()) {
            return jsonPaths;
        }
        // A fallback path can select a scalar in one document and an array or document in the next.
        final Set<String> paths = new HashSet<>(jsonPaths);
        for (MongoDocumentPath path : fallbackPaths) {
            final var value = path.read(document);
            if (value != null && !value.isNull() && !MongoMappingType.isStringConvertible(value)) {
                paths.add(path.pointer());
            }
        }
        return paths;
    }

    private static boolean isJson(MappingField field) {
        return Json.LOGICAL_NAME.equals(field.schema().name());
    }

    /**
     * A plain {@code string} field, not a logical type with a string schema, can write unsupported BSON values as JSON.
     */
    private static boolean isPlainString(Schema schema) {
        return schema.type() == Schema.Type.STRING && schema.name() == null;
    }

    private static UnsupportedSourceTypeHandlingMode handlingMode(JsonNode definition, String field) {
        final var value = definition.get(HANDLING_MODE_OPTION);
        if (value == null) {
            return null;
        }
        final var mode = value.isTextual() ? EnumeratedValue.parse(UnsupportedSourceTypeHandlingMode.class, value.textValue()) : null;
        if (mode == null) {
            throw new ConfigException("Mapping field " + field + " requires " + HANDLING_MODE_OPTION + " to be fail or json");
        }
        return mode;
    }

    private static String requiredText(JsonNode definition, String option, String field) {
        final var value = definition.get(option);
        if (value == null || !value.isTextual()) {
            throw new ConfigException("Mapping field " + field + " requires a string " + option);
        }
        return value.textValue();
    }

    private static Integer integer(JsonNode definition, String option) {
        final var value = definition.get(option);
        if (value == null) {
            return null;
        }
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new ConfigException("Mapping option " + option + " must be a 32-bit integer");
        }
        return value.intValue();
    }
}
