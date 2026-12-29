/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.transforms;

import static io.debezium.data.Envelope.FieldName.AFTER;
import static io.debezium.data.Envelope.FieldName.BEFORE;
import static org.apache.kafka.connect.transforms.util.Requirements.requireStruct;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.ExtractField;
import org.apache.kafka.connect.transforms.Flatten;
import org.apache.kafka.connect.transforms.InsertField;
import org.apache.kafka.connect.transforms.ReplaceField;
import org.apache.kafka.connect.transforms.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;

/**
 * A set of utilities for more easily creating various kinds of transformations.
 */
public class ConnectRecordUtil {

    private static final String UPDATE_DESCRIPTION = "updateDescription";
    public static final String NESTING_SEPARATOR = ".";
    public static final String NESTING_SEPARATOR_REGEX = "\\" + NESTING_SEPARATOR;
    public static final String ROOT_FIELD_NAME = "payload";

    private static final Logger LOGGER = LoggerFactory.getLogger(ConnectRecordUtil.class);

    public record NewEntry(String name, Schema schema, Object value) {
    };

    public static <R extends ConnectRecord<R>> ExtractField<R> extractAfterDelegate() {
        return extractValueDelegate(AFTER);
    }

    public static <R extends ConnectRecord<R>> ExtractField<R> extractBeforeDelegate() {
        return extractValueDelegate(BEFORE);
    }

    public static <R extends ConnectRecord<R>> ExtractField<R> extractUpdateDescriptionDelegate() {
        return extractValueDelegate(UPDATE_DESCRIPTION);
    }

    public static <R extends ConnectRecord<R>> ExtractField<R> extractValueDelegate(String field) {
        ExtractField<R> extractField = new ExtractField.Value<>();
        Map<String, String> delegateConfig = new HashMap<>();
        delegateConfig.put("field", field);
        extractField.configure(delegateConfig);
        return extractField;
    }

    public static <R extends ConnectRecord<R>> ExtractField<R> extractKeyDelegate(String field) {
        ExtractField<R> extractField = new ExtractField.Key<>();
        Map<String, String> delegateConfig = new HashMap<>();
        delegateConfig.put("field", field);
        extractField.configure(delegateConfig);
        return extractField;
    }

    public static <R extends ConnectRecord<R>> InsertField<R> insertStaticValueDelegate(String field, String value, boolean replaceNullWithDefault) {
        InsertField<R> insertDelegate = new InsertField.Value<>();
        Map<String, String> delegateConfig = new HashMap<>();
        delegateConfig.put("static.field", field);
        delegateConfig.put("static.value", value);
        delegateConfig.put("replace.null.with.default", replaceNullWithDefault ? "true" : "false");
        insertDelegate.configure(delegateConfig);
        return insertDelegate;
    }

    public static <R extends ConnectRecord<R>> ReplaceField<R> dropFieldFromValueDelegate(String field) {
        ReplaceField<R> dropFieldDelegate = new ReplaceField.Value<>();
        Map<String, String> delegateConfig = new HashMap<>();
        delegateConfig.put("exclude", field);
        dropFieldDelegate.configure(delegateConfig);
        return dropFieldDelegate;
    }

    public static <R extends ConnectRecord<R>> Flatten<R> flattenValueDelegate(String delimiter) {
        Flatten<R> recordFlattener = new Flatten.Value<>();
        Map<String, String> delegateConfig = new HashMap<>();
        delegateConfig.put("delimiter", delimiter);
        recordFlattener.configure(delegateConfig);
        return recordFlattener;
    }

    public static Struct makeUpdatedValue(Struct originalValue, List<NewEntry> newEntries, Schema updatedSchema) {
        List<String> nestedFields = newEntries.stream().filter(e -> e.name().contains(NESTING_SEPARATOR)).map(e -> e.name()).collect(Collectors.toList());
        return buildUpdatedValue("", originalValue, newEntries, updatedSchema, nestedFields, 0);
    }

    private static Struct buildUpdatedValue(String currentPath, Struct originalValue, List<NewEntry> newEntries, Schema updatedSchema, List<String> nestedFields,
                                            int level) {
        Struct updatedValue = new Struct(updatedSchema);
        for (org.apache.kafka.connect.data.Field field : originalValue.schema().fields()) {
            final Object fieldValue = originalValue.getWithoutDefault(field.name());
            if (fieldValue != null) {
                final String fieldPath = joinPath(currentPath, field.name());
                if (hasNestedChild(fieldPath, nestedFields)) {
                    Struct nestedField = requireStruct(fieldValue, "Nested field");
                    updatedValue.put(field.name(),
                            buildUpdatedValue(fieldPath, nestedField, newEntries, updatedSchema.field(field.name()).schema(), nestedFields, level + 1));
                }
                else {
                    updatedValue.put(field.name(), fieldValue);
                }
            }
        }

        for (NewEntry entry : newEntries) {
            Optional<String> fieldNameToAdd = getFieldName(entry.name(), currentPath, level);
            fieldNameToAdd.ifPresent(s -> updatedValue.put(s, entry.value()));
        }

        List<String> newParentFields = getNewParentFieldsAtLevel(currentPath, originalValue.schema(), nestedFields, level);
        for (String parentFieldName : newParentFields) {
            if (updatedSchema.field(parentFieldName) != null) {
                Schema parentSchema = updatedSchema.field(parentFieldName).schema();
                Struct newParentStruct = new Struct(parentSchema);
                for (NewEntry entry : newEntries) {
                    Optional<String> nestedFieldName = getNestedFieldNameForParent(entry.name(), parentFieldName, currentPath, level);
                    if (nestedFieldName.isPresent()) {
                        newParentStruct.put(nestedFieldName.get(), entry.value());
                    }
                }

                updatedValue.put(parentFieldName, newParentStruct);
            }
        }

        return updatedValue;
    }

    public static Schema makeNewSchema(Schema oldSchema, List<NewEntry> newEntries) {
        List<String> nestedFields = newEntries.stream().filter(e -> e.name().contains(NESTING_SEPARATOR)).map(e -> e.name()).collect(Collectors.toList());
        validateNestedFieldsExist(oldSchema, nestedFields);
        return buildNewSchema("", oldSchema, newEntries, nestedFields, 0);
    }

    private static void validateNestedFieldsExist(Schema schema, List<String> nestedFields) {

        for (String nestedField : nestedFields) {
            String[] parts = nestedField.split(NESTING_SEPARATOR_REGEX);
            Schema currentSchema = schema;

            for (int i = 0; i < parts.length - 1; i++) {
                String parentFieldName = parts[i];
                org.apache.kafka.connect.data.Field field = currentSchema.field(parentFieldName);

                if (field == null) {
                    break;
                }

                if (field.schema().type().isPrimitive()) {
                    throw new DebeziumException(
                            String.format("Field '%s' is a primitive type, not a struct. Cannot add nested field '%s'.",
                                    parentFieldName, nestedField));
                }

                currentSchema = field.schema();
            }
        }
    }

    private static Schema buildNewSchema(String currentPath, Schema oldSchema, List<NewEntry> newEntries, List<String> nestedFields, int level) {
        if (oldSchema.type().isPrimitive()) {
            return oldSchema;
        }

        // Get fields from original schema
        SchemaBuilder newSchemabuilder = SchemaUtil.copySchemaBasics(oldSchema, SchemaBuilder.struct());
        for (org.apache.kafka.connect.data.Field field : oldSchema.fields()) {
            final String fieldPath = joinPath(currentPath, field.name());
            if (hasNestedChild(fieldPath, nestedFields)) {
                newSchemabuilder.field(field.name(), buildNewSchema(fieldPath, field.schema(), newEntries, nestedFields, level + 1));
            }
            else {
                newSchemabuilder.field(field.name(), field.schema());
            }
        }

        LOGGER.debug("Fields copied from the old schema {}", newSchemabuilder.fields());

        for (NewEntry entry : newEntries) {
            Optional<String> currentFieldName = getFieldName(entry.name(), currentPath, level);
            if (currentFieldName.isPresent()) {
                final String fieldToAdd = currentFieldName.get();
                if (newSchemabuilder.field(fieldToAdd) == null) {
                    newSchemabuilder = newSchemabuilder.field(fieldToAdd, entry.schema());
                }
            }
        }

        List<String> newParentFields = getNewParentFieldsAtLevel(currentPath, oldSchema, nestedFields, level);
        for (String parentFieldName : newParentFields) {
            SchemaBuilder parentSchemaBuilder = SchemaBuilder.struct().optional();

            for (NewEntry entry : newEntries) {
                Optional<String> nestedFieldName = getNestedFieldNameForParent(entry.name(), parentFieldName, currentPath, level);
                if (nestedFieldName.isPresent()) {
                    parentSchemaBuilder = parentSchemaBuilder.field(nestedFieldName.get(), entry.schema());
                }
            }

            newSchemabuilder = newSchemabuilder.field(parentFieldName, parentSchemaBuilder.build());
        }

        LOGGER.debug("Newly added fields {}", newSchemabuilder.fields());
        return newSchemabuilder.build();
    }

    private static String joinPath(String prefix, String segment) {
        return prefix.isEmpty() ? segment : prefix + NESTING_SEPARATOR + segment;
    }

    private static boolean hasPrefix(String destinationFieldName, String currentPath, int level) {
        return level == 0 ? currentPath.isEmpty() : destinationFieldName.startsWith(currentPath + NESTING_SEPARATOR);
    }

    private static Optional<String> getFieldName(String destinationFieldName, String currentPath, int level) {
        String[] nestedNames = destinationFieldName.split(NESTING_SEPARATOR_REGEX);
        if (nestedNames.length == level + 1 && hasPrefix(destinationFieldName, currentPath, level)) {
            return Optional.of(nestedNames[level]);
        }

        return Optional.empty();
    }

    private static boolean hasNestedChild(String fieldPath, List<String> nestedFields) {
        final String prefix = fieldPath + NESTING_SEPARATOR;
        return nestedFields.stream().anyMatch(s -> s.startsWith(prefix));
    }

    private static List<String> getNewParentFieldsAtLevel(String currentPath, Schema oldSchema, List<String> nestedFields, int level) {
        List<String> newParents = new java.util.ArrayList<>();
        List<org.apache.kafka.connect.data.Field> existingFields = oldSchema.fields();

        for (String nestedField : nestedFields) {
            String[] parts = nestedField.split(NESTING_SEPARATOR_REGEX);

            if (hasPrefix(nestedField, currentPath, level) && level < parts.length - 1) {
                String field = parts[level];
                boolean exists = existingFields.stream()
                        .anyMatch(f -> f.name().equals(field));

                if (!exists && !newParents.contains(field)) {
                    newParents.add(field);
                }
            }
        }

        return newParents;
    }

    private static Optional<String> getNestedFieldNameForParent(String destinationFieldName, String parentFieldName,
                                                                String currentPath, int level) {
        String[] parts = destinationFieldName.split(NESTING_SEPARATOR_REGEX);
        String expectedPrefix = joinPath(currentPath, parentFieldName) + NESTING_SEPARATOR;

        if (level + 1 < parts.length && destinationFieldName.startsWith(expectedPrefix)) {
            return Optional.of(parts[level + 1]);
        }

        return Optional.empty();
    }
}
