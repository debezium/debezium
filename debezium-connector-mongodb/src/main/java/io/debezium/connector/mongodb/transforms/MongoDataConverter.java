/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.transforms;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonType;
import org.bson.BsonValue;

import io.debezium.DebeziumException;
import io.debezium.connector.mongodb.MongoDbSchema;
import io.debezium.connector.mongodb.transforms.ExtractNewDocumentState.ArrayEncoding;
import io.debezium.connector.mongodb.transforms.ExtractNewDocumentState.BsonTimestampHandlingMode;
import io.debezium.schema.FieldNameSelector;
import io.debezium.schema.FieldNameSelector.FieldNamer;
import io.debezium.schema.SchemaNameAdjuster;

/**
 * MongoDataConverter handles translating MongoDB strings to Kafka Connect schemas and row data to Kafka
 * Connect records.
 *
 * @author Sairam Polavarapu
 * @author Anisha Mohanty
 */
public class MongoDataConverter {
    public static final String SCHEMA_NAME_REGEX = MongoDbSchema.SCHEMA_NAME_REGEX;

    private final ArrayEncoding arrayEncoding;
    private final FieldNamer<String> fieldNamer;

    /**
     * Whether to adjust certain field values to conform with Avro requirements.
     */
    private final boolean sanitizeValue;

    private final BsonTimestampHandlingMode bsonTimestampHandlingMode;

    public MongoDataConverter(ArrayEncoding arrayEncoding, FieldNamer<String> fieldNamer, boolean sanitizeValue,
                              BsonTimestampHandlingMode bsonTimestampHandlingMode) {
        this.arrayEncoding = arrayEncoding;
        this.fieldNamer = fieldNamer;
        this.sanitizeValue = sanitizeValue;
        this.bsonTimestampHandlingMode = bsonTimestampHandlingMode;
    }

    public MongoDataConverter(ArrayEncoding arrayEncoding, FieldNamer<String> fieldNamer, boolean sanitizeValue) {
        this(arrayEncoding, fieldNamer, sanitizeValue, BsonTimestampHandlingMode.CONNECT);
    }

    public MongoDataConverter(ArrayEncoding arrayEncoding) {
        this(arrayEncoding, FieldNameSelector.defaultNonRelationalSelector(SchemaNameAdjuster.NO_OP), false);
    }

    /**
     * Parses a BsonDocument and builds a schema map
     *
     * @param document the BsonDocument to parse
     * @return a map representing the schema of the document
     */
    public Map<String, Map<Object, BsonType>> parseBsonDocument(BsonDocument document) {
        if (document.isEmpty()) {
            return new LinkedHashMap<>();
        }

        Map<String, Map<Object, BsonType>> schemaMap = new LinkedHashMap<>();

        for (Entry<String, BsonValue> entry : document.entrySet()) {
            String key = entry.getKey();
            BsonValue value = entry.getValue();
            BsonType type = value.getBsonType();

            switch (type) {
                case ARRAY:
                    schemaMap.put(key, Map.of(traverseArray(value.asArray()), BsonType.ARRAY));
                    break;
                case DOCUMENT:
                    schemaMap.put(key, Map.of(parseBsonDocument(value.asDocument()), BsonType.DOCUMENT));
                    break;
                default:
                    schemaMap.put(key, Map.of(value, type));
                    break;
            }
        }
        return schemaMap;
    }

    /**
     * Strategy interface for handling array encoding
     */
    private interface ArrayEncodingStrategy {
        void processDocument(Map<String, Map<Object, BsonType>> documentSchema,
                             Map<Object, BsonType> unifiedSchema,
                             int index);

        void finalizeSchema(Map<Object, BsonType> unifiedSchema, boolean hasPrimitiveElements);
    }

    /**
     * Strategy for ARRAY encoding: merges all document schemas into one unified schema
     */
    private class ArrayEncodingArrayStrategy implements ArrayEncodingStrategy {
        private final Map<String, Map<Object, BsonType>> mergedDocumentSchema = new LinkedHashMap<>();
        private final Map<String, Set<Schema>> fieldSchemas = new LinkedHashMap<>();
        private boolean hasDocumentElement = false;

        @Override
        public void processDocument(Map<String, Map<Object, BsonType>> documentSchema,
                                    Map<Object, BsonType> unifiedSchema,
                                    int index) {
            hasDocumentElement = true;
            mergeSchemas(mergedDocumentSchema, documentSchema, fieldSchemas);
        }

        @Override
        public void finalizeSchema(Map<Object, BsonType> unifiedSchema, boolean hasPrimitiveElements) {
            if (!mergedDocumentSchema.isEmpty() || (hasDocumentElement && !hasPrimitiveElements)) {
                unifiedSchema.put(mergedDocumentSchema, BsonType.DOCUMENT);
            }
        }
    }

    /**
     * Strategy for DOCUMENT encoding: preserves each document as a separate indexed entry
     */
    private class ArrayEncodingDocumentStrategy implements ArrayEncodingStrategy {
        @Override
        public void processDocument(Map<String, Map<Object, BsonType>> documentSchema,
                                    Map<Object, BsonType> unifiedSchema,
                                    int index) {
            // Wrap document schema with its index to ensure uniqueness in the map
            // This prevents identical schemas from overwriting each other
            final Map<Integer, Map<String, Map<Object, BsonType>>> indexedSchema = new LinkedHashMap<>();
            indexedSchema.put(index, documentSchema);
            unifiedSchema.put(indexedSchema, BsonType.DOCUMENT);
        }

        @Override
        public void finalizeSchema(Map<Object, BsonType> unifiedSchema, boolean hasPrimitiveElements) {
            // No finalization needed for DOCUMENT encoding
        }
    }

    /**
     * Traverses a BsonArray and builds a unified schema for the array elements
     *
     * @param array the BsonArray to traverse
     * @return a map representing the unified schema of the array elements
     */
    public Map<Object, BsonType> traverseArray(BsonArray array) {
        final Map<Object, BsonType> unifiedSchema = new LinkedHashMap<>();
        final List<Object> arrayElementList = new ArrayList<>();

        // Select strategy based on array encoding mode
        final var strategy = arrayEncoding == ArrayEncoding.ARRAY
                ? new ArrayEncodingArrayStrategy()
                : new ArrayEncodingDocumentStrategy();

        int documentIndex = 0;
        for (BsonValue value : array) {

            switch (value.getBsonType()) {
                case ARRAY:
                    unifiedSchema.put(traverseArray(value.asArray()), BsonType.ARRAY);
                    break;
                case DOCUMENT:
                    final Map<String, Map<Object, BsonType>> documentSchema = parseBsonDocument(value.asDocument());
                    strategy.processDocument(documentSchema, unifiedSchema, documentIndex++);
                    break;
                default:
                    arrayElementList.add(value);
                    break;
            }
        }

        // Finalize schema based on strategy
        strategy.finalizeSchema(unifiedSchema, !arrayElementList.isEmpty());

        // Handle primitive array elements
        if (!arrayElementList.isEmpty()) {
            final Set<BsonType> types = new LinkedHashSet<>();
            for (Object element : arrayElementList) {
                if (element instanceof BsonValue) {
                    types.add(((BsonValue) element).getBsonType());
                }
            }
            unifiedSchema.put(arrayElementList, types.size() == 1 ? types.iterator().next() : BsonType.ARRAY);
        }
        return unifiedSchema;
    }

    /**
     * Checks if a value is a nested structure (either a map or a list)
     */
    private boolean isNestedMapObject(Object value) {
        return value instanceof Map && !((Map<?, ?>) value).isEmpty();
    }

    /**
     * Checks if a value is an empty nested structure
     */
    private boolean isEmptyNestedMapObject(Object value) {
        return value instanceof Map && ((Map<?, ?>) value).isEmpty();
    }

    /**
     * Checks if a value is a nested list structure
     */
    private boolean isNestedListObject(Object value) {
        return value instanceof List && !((List<?>) value).isEmpty();
    }

    /**
     * Checks if a value is the same as a BsonType
     */
    private boolean isSameType(Object value, BsonType type) {
        return Objects.equals(value, type);
    }

    /**
     * Checks if an object is an indexed schema wrapper created by ArrayEncodingDocumentStrategy.
     */
    private boolean isIndexedSchemaWrapper(Object object) {
        return object instanceof Map<?, ?> wrapper
                && !wrapper.isEmpty()
                && wrapper.keySet().iterator().next() instanceof Integer;
    }

    /**
     * Merges two schemas into a base schema only for ARRAY encoding
     *
     * @param baseDocument   the base document schema
     * @param subDocument    the sub document schema to merge
     * @param fieldSchemas   the field schemas to update
     */
    private void mergeSchemas(Map<String, Map<Object, BsonType>> baseDocument,
                              Map<String, Map<Object, BsonType>> subDocument,
                              Map<String, Set<Schema>> fieldSchemas) {

        for (Entry<String, Map<Object, BsonType>> entry : subDocument.entrySet()) {
            String field = entry.getKey();
            Map<Object, BsonType> newValue = entry.getValue();
            BsonType type = newValue.values().iterator().next();
            Schema schema = getSchema(type);
            Object value = newValue.keySet().iterator().next();

            if (type == BsonType.NULL) {
                baseDocument.putIfAbsent(field, new LinkedHashMap<>(newValue));
                continue;
            }

            fieldSchemas.computeIfAbsent(field, k -> new LinkedHashSet<>()).add(schema);

            if (isNestedMapObject(value) && type == BsonType.DOCUMENT) {
                baseDocument.merge(field, new LinkedHashMap<>(newValue), this::unionFieldSchema);
            }
            else {
                if (fieldSchemas.get(field).size() > 1) {
                    throw new DebeziumException("Array elements with different Bson types are not supported: " + fieldSchemas);
                }
                else {
                    baseDocument.merge(field, new LinkedHashMap<>(newValue), this::unionFieldSchema);
                }
            }
        }
    }

    private Map<Object, BsonType> unionFieldSchema(Map<Object, BsonType> existing, Map<Object, BsonType> incoming) {
        Entry<Object, BsonType> existingEntry = existing.entrySet().iterator().next();
        Entry<Object, BsonType> incomingEntry = incoming.entrySet().iterator().next();
        if (existingEntry.getValue() != incomingEntry.getValue()) {
            return incomingEntry.getValue() == BsonType.NULL ? existing : incoming;
        }
        Map<Object, BsonType> union = new LinkedHashMap<>();
        union.put(unionValue(existingEntry.getKey(), incomingEntry.getKey(), incomingEntry.getValue()), incomingEntry.getValue());
        return union;
    }

    @SuppressWarnings("unchecked")
    private Object unionValue(Object existing, Object incoming, BsonType type) {
        if (!(existing instanceof Map<?, ?> existingMap) || !(incoming instanceof Map<?, ?> incomingMap)) {
            return incoming;
        }
        if (type == BsonType.DOCUMENT) {
            Map<String, Map<Object, BsonType>> union = new LinkedHashMap<>((Map<String, Map<Object, BsonType>>) existingMap);
            mergeSchemas(union, (Map<String, Map<Object, BsonType>>) incomingMap, new LinkedHashMap<>());
            return union;
        }
        if (type == BsonType.ARRAY) {
            if (incomingMap.isEmpty()) {
                return existingMap;
            }
            Map<Object, BsonType> union = new LinkedHashMap<>((Map<Object, BsonType>) existingMap);
            for (Entry<Object, BsonType> element : ((Map<Object, BsonType>) incomingMap).entrySet()) {
                Object sameKind = union.entrySet().stream()
                        .filter(e -> e.getValue() == element.getValue() && e.getKey() instanceof Map && element.getKey() instanceof Map)
                        .map(Entry::getKey)
                        .findFirst()
                        .orElse(null);
                if (sameKind != null) {
                    union.remove(sameKind);
                    union.put(unionValue(sameKind, element.getKey(), element.getValue()), element.getValue());
                }
                else {
                    union.put(element.getKey(), element.getValue());
                }
            }
            return union;
        }
        return incoming;
    }

    public void buildSchema(Map<String, Map<Object, BsonType>> map, SchemaBuilder builder) {
        for (Entry<String, Map<Object, BsonType>> entry : map.entrySet()) {
            String key = fieldNamer.fieldNameFor(entry.getKey());
            for (Entry<Object, BsonType> objectBsonTypeEntry : entry.getValue().entrySet()) {
                schema(key, objectBsonTypeEntry, builder);
            }
        }
    }

    /**
     * Builds the schema for a given key and entry
     *
     * @param key    the key to build the schema for
     * @param entry  the entry containing the value and its BsonType
     * @param builder the SchemaBuilder to build the schema
     */
    public void schema(String key, Entry<Object, BsonType> entry, SchemaBuilder builder) {
        if (builder.field(key) != null) {
            return;
        }

        Object obj = entry.getKey();
        BsonType type = entry.getValue();
        switch (type) {
            case NULL:
            case STRING:
            case JAVASCRIPT:
            case OBJECT_ID:
            case DECIMAL128:
            case SYMBOL:
            case MIN_KEY:
            case MAX_KEY:
                builder.field(key, Schema.OPTIONAL_STRING_SCHEMA);
                break;
            case DOUBLE:
                builder.field(key, Schema.OPTIONAL_FLOAT64_SCHEMA);
                break;

            case BINARY:
                builder.field(key, Schema.OPTIONAL_BYTES_SCHEMA);
                break;

            case INT32:
                builder.field(key, Schema.OPTIONAL_INT32_SCHEMA);
                break;

            case INT64:
                builder.field(key, Schema.OPTIONAL_INT64_SCHEMA);
                break;

            case DATE_TIME:
                builder.field(key, Timestamp.builder().optional().build());
                break;

            case TIMESTAMP:
                builder.field(key, timestampSchema());
                break;

            case BOOLEAN:
                builder.field(key, Schema.OPTIONAL_BOOLEAN_SCHEMA);
                break;

            case JAVASCRIPT_WITH_SCOPE:
                final SchemaBuilder jsWithScope = SchemaBuilder.struct().name(builder.name() + "." + key);
                jsWithScope.field("code", Schema.OPTIONAL_STRING_SCHEMA);
                final SchemaBuilder scope = SchemaBuilder.struct().name(jsWithScope.name() + ".scope").optional();
                final BsonDocument scopeDocument = ((BsonValue) obj).asJavaScriptWithScope().getScope();
                buildSchema(parseBsonDocument(scopeDocument), scope);

                jsWithScope.field("scope", scope.build());
                builder.field(key, jsWithScope);
                break;

            case REGULAR_EXPRESSION:
                builder.field(key, MongoDbSchema.REGULAR_EXPRESSION_SCHEMA);
                break;

            case DOCUMENT:
                if (obj instanceof Map<?, ?> map) {
                    if (map.isEmpty()) {
                        builder.field(key, SchemaBuilder.struct().optional().build());
                    }
                    else {
                        SchemaBuilder documentBuilder = SchemaBuilder.struct().name(builder.name() + "." + key).optional();
                        for (Entry<?, ?> doc : map.entrySet()) {
                            String fieldName = fieldNamer.fieldNameFor(doc.getKey().toString());
                            Object value = doc.getValue();

                            if (value instanceof Map<?, ?> nestedMap) {
                                for (Entry<?, ?> nestedDoc : nestedMap.entrySet()) {
                                    schema(fieldName, (Entry<Object, BsonType>) nestedDoc, documentBuilder);
                                }
                            }
                        }
                        builder.field(key, documentBuilder.build());
                    }
                }
                break;

            case ARRAY:
                if (!isNestedMapObject(obj)) {
                    switch (arrayEncoding) {
                        case ARRAY:
                            builder.field(key, SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().build());
                            break;
                        case DOCUMENT:
                            builder.field(key, SchemaBuilder.struct().name(builder.name() + "." + key).optional().build());
                            break;
                    }
                }
                else {
                    switch (arrayEncoding) {
                        case ARRAY:
                            for (Entry<?, ?> doc : ((Map<?, ?>) obj).entrySet()) {
                                Object object = doc.getKey();

                                if (object instanceof Map<?, ?> map) {
                                    SchemaBuilder nestedBuilder = SchemaBuilder.struct().name(builder.name() + "." + key).optional();
                                    handleNestedArray(key, map, builder, nestedBuilder, false);
                                }
                                else if (object instanceof List<?> list) {
                                    handleSimpleArray(key, list, builder, false);
                                }
                            }
                            if (builder.field(key) == null && ((Map<?, ?>) obj).get(Map.of()) == BsonType.DOCUMENT) {
                                builder.field(key, SchemaBuilder.array(SchemaBuilder.struct().name(builder.name() + "." + key).optional().build()).optional().build());
                            }
                            break;
                        case DOCUMENT:
                            SchemaBuilder documentBuilder = createDocumentBuilder(builder, key);
                            int fieldIndex = 0;
                            for (Entry<?, ?> doc : ((Map<?, ?>) obj).entrySet()) {
                                Object object = doc.getKey();

                                if (isNestedListObject(object)) {
                                    parseArrayLists(documentBuilder, (List<?>) object);
                                }
                                else if (isIndexedSchemaWrapper(object)) {
                                    @SuppressWarnings("unchecked")
                                    final var indexedWrapper = (Map<Integer, Map<?, ?>>) object;
                                    for (Entry<Integer, ?> indexedEntry : indexedWrapper.entrySet()) {
                                        final var index = indexedEntry.getKey();
                                        final var documentSchema = (Map<?, ?>) indexedEntry.getValue();

                                        final var documentMapBuilder = SchemaBuilder.struct()
                                                .name(documentBuilder.name() + "." + arrayElementStructName(index)).optional();

                                        parseMapLists(documentMapBuilder, documentBuilder, documentSchema, builder.name() + "." + key, index);

                                        if (!documentMapBuilder.fields().isEmpty()) {
                                            documentBuilder.field(arrayElementStructName(index), documentMapBuilder.build());
                                        }
                                    }
                                }
                                else if (isNestedMapObject(object)) {
                                    SchemaBuilder documentMapBuilder = SchemaBuilder.struct()
                                            .name(documentBuilder.name() + "." + arrayElementStructName(fieldIndex)).optional();

                                    parseMapLists(documentMapBuilder, documentBuilder, (Map<?, ?>) object, builder.name() + "." + key, fieldIndex);

                                    if (!documentMapBuilder.fields().isEmpty()) {
                                        documentBuilder.field(arrayElementStructName(fieldIndex++), documentMapBuilder.build());
                                    }
                                }
                            }

                            if (!documentBuilder.schema().name().equals(builder.schema().name())) {
                                builder.field(key, documentBuilder.build());
                            }
                            else {
                                for (Field field : documentBuilder.fields()) {
                                    builder.field(field.name(), field.schema());
                                }
                            }
                            break;
                    }
                }
                break;
            default:
                break;
        }
    }

    /**
     * Parses a map of array objects and adds them to the document builder
     */
    private void parseMapLists(SchemaBuilder documentMapBuilder, SchemaBuilder documentBuilder, Map<?, ?> map, String parentKey, int fieldIndex) {
        for (Entry<?, ?> entry : map.entrySet()) {

            String entryKey = fieldNamer.fieldNameFor(entry.getKey().toString());
            Object entryValue = entry.getValue();

            if (isNestedMapObject(entryValue)) {
                for (Entry<?, ?> subEntry : ((Map<?, ?>) entryValue).entrySet()) {

                    if (((Map<?, ?>) entryValue).size() == 1) {
                        if (isEmptyNestedMapObject(subEntry.getKey()) && isSameType(subEntry.getValue(), BsonType.ARRAY)) {
                            // parse empty arrays
                            String arrayKey = fieldNamer.fieldNameFor(documentMapBuilder.name() + "." + entryKey);
                            documentMapBuilder.field(entryKey, SchemaBuilder.struct().name(arrayKey).optional().build());
                        }
                        else if (isNestedMapObject(subEntry.getKey()) && isSameType(subEntry.getValue(), BsonType.ARRAY)) {
                            // parse nested arrays
                            SchemaBuilder documentArrayBuilder = SchemaBuilder.struct()
                                    .name(documentMapBuilder.name() + "." + entryKey).optional();
                            schema(entryKey, (Entry<Object, BsonType>) subEntry, documentArrayBuilder);
                            documentMapBuilder.field(entryKey, documentArrayBuilder.build());
                        }
                        else if (isNestedMapObject(subEntry.getKey()) && isSameType(subEntry.getValue(), BsonType.DOCUMENT)) {
                            // parse nested documents
                            schema(entryKey, (Entry<Object, BsonType>) subEntry, documentMapBuilder);
                        }
                        else if (isEmptyNestedMapObject(subEntry.getKey()) && isSameType(subEntry.getValue(), BsonType.DOCUMENT)) {
                            // parse empty documents
                            String docKey = fieldNamer.fieldNameFor(documentMapBuilder.name() + "." + entryKey);
                            documentMapBuilder.field(entryKey, SchemaBuilder.struct().name(docKey).optional().build());
                        }
                        else {
                            // parse default values
                            BsonValue bsonValue = (BsonValue) subEntry.getKey();
                            documentMapBuilder.field(entryKey, getSchema(bsonValue.getBsonType()));
                        }
                    }
                    else {
                        SchemaBuilder documentElementBuilder = SchemaBuilder.struct()
                                .name(parentKey + "." + arrayElementStructName(fieldIndex)).optional();
                        schema(entryKey, (Entry<Object, BsonType>) subEntry, documentElementBuilder);
                        documentBuilder.field(arrayElementStructName(fieldIndex++), documentElementBuilder.build());
                    }
                }
            }
            else if (isNestedListObject(entry.getKey())) {
                parseArrayLists(documentMapBuilder, (List<?>) entry.getKey());
            }
        }
    }

    /**
     * Parses list of array objects and adds them to the document builder
     */
    private void parseArrayLists(SchemaBuilder documentMapBuilder, List<?> list) {
        for (int index = 0; index < list.size(); index++) {
            if (list.get(index) instanceof BsonValue bsonValue) {
                documentMapBuilder.field(arrayElementStructName(index), getSchema(bsonValue.getBsonType()));
            }
        }
    }

    /**
     * Creates a document builder with appropriate name based on the parent builder and key
     */
    private SchemaBuilder createDocumentBuilder(SchemaBuilder parentBuilder, String key) {
        if (parentBuilder.name().endsWith(key)) {
            return SchemaBuilder.struct().name(parentBuilder.name()).optional();
        }

        return SchemaBuilder.struct().name(parentBuilder.name() + "." + key).optional();
    }

    /**
     * Handles nested arrays and arrays of documents in the schema
     */
    private void handleNestedArray(String key, Map<?, ?> map, SchemaBuilder builder, SchemaBuilder nestedBuilder, boolean nested) {
        for (Entry<?, ?> doc : map.entrySet()) {
            Object docKey = doc.getKey();
            Object docValue = doc.getValue();

            if (docKey instanceof List<?> list) {
                handleSimpleArray(key, list, builder, true);
            }
            else if (docKey instanceof Map<?, ?> nestedMap) {
                if (docValue.equals(BsonType.ARRAY)) {
                    handleSimpleArray(key, new ArrayList<>(nestedMap.values()), builder, true);
                }
                else if (docValue.equals(BsonType.DOCUMENT)) {
                    SchemaBuilder documentArrayBuilder = SchemaBuilder.struct().optional();
                    handleNestedArray(key, nestedMap, builder, documentArrayBuilder, true);
                    if (nestedMap.isEmpty() && builder.field(key) == null) {
                        builder.field(key, SchemaBuilder.array(SchemaBuilder.array(documentArrayBuilder.build()).optional().build()).optional().build());
                    }
                }
            }
            else if (docValue instanceof Map<?, ?> nestedMap) {
                String docKeyString = fieldNamer.fieldNameFor(docKey.toString());
                validateSingleTypeMap(nestedMap);
                if (nestedBuilder.field(docKeyString) == null && !nestedMap.isEmpty()) {
                    schema(docKeyString, (Entry<Object, BsonType>) nestedMap.entrySet().iterator().next(), nestedBuilder);
                }
                else {
                    for (Entry<?, ?> subEntry : nestedMap.entrySet()) {
                        schema(docKeyString, (Entry<Object, BsonType>) subEntry, nestedBuilder);
                    }
                }
            }
        }

        if (!nestedBuilder.fields().isEmpty() && builder.field(key) == null) {
            if (nested) {
                builder.field(key, SchemaBuilder.array(SchemaBuilder.array(nestedBuilder.build()).optional().build()).optional().build());
            }
            else {
                builder.field(key, SchemaBuilder.array(nestedBuilder.build()).optional().build());
            }
        }
    }

    /**
     * Handles simple arrays in the schema
     */
    private void handleSimpleArray(String key, List<?> list, SchemaBuilder builder, boolean nested) {
        if (builder.field(key) != null) {
            return;
        }

        BsonType elementType = validateSingleTypeArray(list);
        SchemaBuilder arraySchema = SchemaBuilder.array(getSchema(elementType)).optional();

        builder.field(key, nested
                ? SchemaBuilder.array(arraySchema.optional().build()).optional().build()
                : arraySchema.build());
    }

    /**
     * Validates that all elements in the array are of the same BsonType
     */
    private BsonType validateSingleTypeArray(List<?> list) {
        List<Schema> types = list.stream()
                .map(o -> getSchema(((BsonValue) o).getBsonType()))
                .distinct()
                .toList();

        if (types.size() > 1) {
            throw new DebeziumException("Array elements with different Bson types are not supported: " + list);
        }

        return ((BsonValue) list.get(0)).getBsonType();
    }

    /**
     * Validates that all elements in the map are of the same BsonType
     */
    private void validateSingleTypeMap(Map<?, ?> map) {
        List<Schema> types = map.values().stream()
                .map(o -> getSchema(((BsonType) o)))
                .distinct()
                .toList();

        if (types.size() > 1) {
            throw new DebeziumException("Array elements with different Bson types are not supported: " + map);
        }

        map.values().iterator().next();
    }

    private Schema timestampSchema() {
        return bsonTimestampHandlingMode == BsonTimestampHandlingMode.STRUCT
                ? MongoDbSchema.BSON_TIMESTAMP_SCHEMA
                : Timestamp.builder().optional().build();
    }

    /**
     * Returns the schema for a given BsonType
     */
    public Schema getSchema(BsonType type) {
        switch (type) {
            case NULL:
            case STRING:
            case JAVASCRIPT:
            case OBJECT_ID:
            case DECIMAL128:
            case SYMBOL:
            case MIN_KEY:
            case MAX_KEY:
                return Schema.OPTIONAL_STRING_SCHEMA;

            case DOUBLE:
                return Schema.OPTIONAL_FLOAT64_SCHEMA;

            case BINARY:
                return Schema.OPTIONAL_BYTES_SCHEMA;

            case INT32:
                return Schema.OPTIONAL_INT32_SCHEMA;

            case INT64:
                return Schema.OPTIONAL_INT64_SCHEMA;

            case TIMESTAMP:
                return timestampSchema();

            case DATE_TIME:
                return Timestamp.builder().optional().build();

            case BOOLEAN:
                return Schema.OPTIONAL_BOOLEAN_SCHEMA;

            case REGULAR_EXPRESSION:
                return MongoDbSchema.REGULAR_EXPRESSION_SCHEMA;

            case ARRAY:
                switch (arrayEncoding) {
                    case ARRAY:
                        return SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().build();
                    case DOCUMENT:
                        return SchemaBuilder.struct().optional().build();
                }

            case DOCUMENT:
                return SchemaBuilder.struct().optional().build();

            default:
                throw new IllegalArgumentException("The value type " + type + " is not supported for sub schema");
        }
    }

    /**
     * Builds a Struct from a BsonValue based on the provided schema
     *
     * @param bsonValueEntry the BsonValue entry to convert
     * @param schema         the schema for the Struct
     * @param struct         the Struct to populate with converted values
     */
    public void buildStruct(Entry<String, BsonValue> bsonValueEntry, Schema schema, Struct struct) {
        Object colValue = null;
        String key = fieldNamer.fieldNameFor(bsonValueEntry.getKey());
        BsonValue value = bsonValueEntry.getValue();
        BsonType type = value.getBsonType();

        switch (type) {
            case JAVASCRIPT_WITH_SCOPE:
                final Schema jsSchema = schema.field(key).schema();
                final Struct jsStruct = new Struct(jsSchema);
                final Schema scopeSchema = jsSchema.field("scope").schema();
                final Struct jsScopeStruct = new Struct(scopeSchema);
                jsStruct.put("code", value.asJavaScriptWithScope().getCode());
                final BsonDocument scopeDocument = value.asJavaScriptWithScope().getScope();

                for (final Entry<String, BsonValue> entry : scopeDocument.entrySet()) {
                    buildStruct(entry, scopeSchema, jsScopeStruct);
                }

                jsStruct.put("scope", jsScopeStruct);
                colValue = jsStruct;
                break;

            case REGULAR_EXPRESSION:
                colValue = buildRegularExpression(value, schema.field(key).schema());
                break;

            case ARRAY:
                if (value.asArray().isEmpty()) {
                    if (sanitizeValue) {
                        return;
                    }
                    switch (arrayEncoding) {
                        case ARRAY:
                            colValue = new ArrayList<>();
                            break;
                        case DOCUMENT:
                            final Schema fieldSchema = schema.field(key).schema();
                            colValue = new Struct(fieldSchema);
                            break;
                    }
                }
                else {
                    switch (arrayEncoding) {
                        case ARRAY:
                            Schema arraySchema = schema.field(key).schema().type() == Schema.Type.ARRAY
                                    ? schema.field(key).schema().valueSchema()
                                    : schema.field(key).schema();
                            colValue = buildArray(value.asArray(), arraySchema, new ArrayList<>());
                            break;
                        case DOCUMENT:
                            final BsonArray array = value.asArray();
                            final Map<String, BsonValue> convertedArray = new HashMap<>();
                            Schema arraySchemaForDocument = schema.field(key).schema();

                            Struct arrayStruct = new Struct(arraySchemaForDocument);
                            for (int i = 0; i < array.size(); i++) {
                                convertedArray.put(arrayElementStructName(i), array.get(i));
                            }

                            for (Entry<String, BsonValue> entry : convertedArray.entrySet()) {
                                buildStruct(entry, arraySchemaForDocument, arrayStruct);
                            }

                            colValue = arrayStruct;
                            break;
                    }
                }
                break;

            case DOCUMENT:
                Field field = schema.field(key);
                if (field == null) {
                    throw new DebeziumException("Can't find field: " + key + " in schema " + schema);
                }
                Schema documentSchema = field.schema();
                Struct documentStruct = new Struct(documentSchema);
                BsonDocument doc = value.asDocument();

                for (Entry<String, BsonValue> entry : doc.entrySet()) {
                    buildStruct(entry, documentSchema, documentStruct);
                }

                colValue = documentStruct;
                break;

            default:
                colValue = getObject(value);
                break;

        }

        if (type != BsonType.UNDEFINED) {
            struct.put(key, colValue);
        }
    }

    /**
     * Returns the name of the array element struct based on its index.
     */
    protected String arrayElementStructName(int i) {
        return "_" + i;
    }

    private Struct buildRegularExpression(BsonValue value, Schema schema) {
        final var regexStruct = new Struct(schema);
        regexStruct.put("regex", value.asRegularExpression().getPattern());
        regexStruct.put("options", value.asRegularExpression().getOptions());
        return regexStruct;
    }

    /**
     * Converts a BsonValue to an Object based on its type.
     *
     * @param value the BsonValue to convert
     * @return the converted Object
     */
    private Object getObject(BsonValue value) {
        BsonType type = value.getBsonType();
        Object colValue = null;
        switch (type) {
            case REGULAR_EXPRESSION:
                colValue = buildRegularExpression(value, MongoDbSchema.REGULAR_EXPRESSION_SCHEMA);
                break;

            case STRING:
                colValue = value.asString().getValue();
                break;

            case OBJECT_ID:
                colValue = value.asObjectId().getValue().toString();
                break;

            case DECIMAL128:
                colValue = value.asDecimal128().getValue().toString();
                break;

            case DOUBLE:
                colValue = value.asDouble().getValue();
                break;

            case BINARY:
                colValue = value.asBinary().getData();
                break;

            case INT32:
                colValue = value.asInt32().getValue();
                break;

            case INT64:
                colValue = value.asInt64().getValue();
                break;

            case BOOLEAN:
                colValue = value.asBoolean().getValue();
                break;

            case DATE_TIME:
                colValue = new Date(value.asDateTime().getValue());
                break;

            case TIMESTAMP:
                if (bsonTimestampHandlingMode == BsonTimestampHandlingMode.STRUCT) {
                    // Both BSON components are unsigned 32-bit values, widened to signed 64-bit so the
                    // full unsigned range stays exact (Connect has no unsigned types).
                    Struct timestampStruct = new Struct(MongoDbSchema.BSON_TIMESTAMP_SCHEMA);
                    timestampStruct.put("time", Integer.toUnsignedLong(value.asTimestamp().getTime()));
                    timestampStruct.put("increment", Integer.toUnsignedLong(value.asTimestamp().getInc()));
                    colValue = timestampStruct;
                    break;
                }
                colValue = new Date(1000L * Integer.toUnsignedLong(value.asTimestamp().getTime()));
                break;

            case JAVASCRIPT:
                colValue = value.asJavaScript().getCode();
                break;

            case SYMBOL:
                colValue = value.asSymbol().getSymbol();
                break;

            // MinKey and MaxKey carry no value of their own; represent them by their canonical name.
            case MIN_KEY:
                colValue = "MinKey";
                break;

            case MAX_KEY:
                colValue = "MaxKey";
                break;

            default:
                break;
        }
        return colValue;
    }

    /**
     * Builds an array of objects from a BsonArray based on the provided schema
     *
     * @param array  the BsonArray to convert
     * @param schema the schema for the array elements
     * @param values the list to populate with converted values
     * @return the populated list of objects
     */
    private Object buildArray(BsonArray array, Schema schema, ArrayList<Object> values) {
        for (BsonValue value : array) {
            BsonType type = value.getBsonType();
            switch (type) {
                case ARRAY:
                    ArrayList<Object> subValues = new ArrayList<>();
                    for (BsonValue arrayValue : value.asArray()) {
                        BsonType valueBsonType = arrayValue.getBsonType();
                        switch (valueBsonType) {
                            case ARRAY:
                                subValues.add(buildArray(arrayValue.asArray(), schema, new ArrayList<>()));
                                break;
                            case DOCUMENT:
                                BsonDocument doc = arrayValue.asDocument();
                                Struct struct = new Struct(schema.valueSchema());
                                for (Entry<String, BsonValue> entry : doc.entrySet()) {
                                    buildStruct(entry, schema.valueSchema(), struct);
                                }
                                subValues.add(struct);
                                break;
                            default:
                                subValues.add(getObject(arrayValue));
                                break;
                        }
                    }
                    if (!subValues.isEmpty()) {
                        values.add(subValues);
                    }
                    break;

                case DOCUMENT:
                    BsonDocument doc = value.asDocument();
                    Struct struct = new Struct(schema);
                    for (Entry<String, BsonValue> entry : doc.entrySet()) {
                        buildStruct(entry, schema, struct);
                    }
                    values.add(struct);
                    break;

                case REGULAR_EXPRESSION:
                    values.add(buildRegularExpression(value, schema));
                    break;

                default:
                    values.add(getObject(value));
            }
        }
        return values;
    }
}
