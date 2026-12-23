/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;

import io.debezium.data.Json;
import io.debezium.data.Uuid;
import io.debezium.util.ByteBuffers;

/**
 * Detects event field values that are the unavailable value placeholder, i.e. values that the database
 * did not provide in the change event.
 */
public class UnavailableValueDetector {

    private final String placeholder;
    private final ByteBuffer placeholderBytes;
    private final Map<String, String> placeholderMap;
    private final String placeholderJson;
    private final String placeholderUuid;
    private final List<Integer> placeholderIntArray;
    private final List<Long> placeholderLongArray;

    public UnavailableValueDetector(byte[] unavailableValuePlaceholder) {
        this.placeholder = new String(unavailableValuePlaceholder);
        this.placeholderBytes = ByteBuffer.wrap(unavailableValuePlaceholder);
        this.placeholderMap = Map.of(placeholder, placeholder);
        this.placeholderJson = "{\"" + placeholder + "\":\"" + placeholder + "\"}";
        this.placeholderUuid = UUID.nameUUIDFromBytes(unavailableValuePlaceholder).toString();
        this.placeholderIntArray = new ArrayList<>(unavailableValuePlaceholder.length);
        this.placeholderLongArray = new ArrayList<>(unavailableValuePlaceholder.length);
        for (byte b : unavailableValuePlaceholder) {
            placeholderIntArray.add((int) b);
            placeholderLongArray.add((long) b);
        }
    }

    public boolean isUnavailable(Field field, Object value) {
        final Schema schema = field.schema();
        if (schema.type() == Schema.Type.ARRAY && value != null) {
            // Special use case to inspect by element
            for (Object element : (Collection<?>) value) {
                if (isUnavailable(schema.valueSchema(), element)) {
                    return true;
                }
            }
            // Case for whole array value representing unavailable value
            return isUnavailableArray(schema, value);
        }
        return isUnavailable(schema, value);
    }

    private boolean isUnavailable(Schema schema, Object value) {
        switch (schema.type()) {
            case BYTES:
                if (value instanceof byte[] valueArray) {
                    return ByteBuffers.equals(placeholderBytes, valueArray);
                }
                else if (value instanceof ByteBuffer valueBuffer) {
                    return placeholderBytes.equals(valueBuffer);
                }
                return false;
            case MAP:
                return placeholderMap.equals(value);
            case STRING:
                // Both PostgreSQL HSTORE and JSON/JSONB have a schema name of "json".
                // PostgreSQL HSTORE fields use a JSON-like unavailable value placeholder, e.g., {"key":"value"},
                // while JSON/JSONB fields use a simple string placeholder.
                // This condition is needed to handle both cases:
                // - HSTORE unavailable value placeholders (as JSON objects)
                // - JSON/JSONB unavailable value placeholders (as strings)
                // PostgreSQL UUID[] fields use a UUID derived from the placeholder as their only element.
                return placeholder.equals(value)
                        || (Json.LOGICAL_NAME.equals(schema.name()) && placeholderJson.equals(value))
                        || (Uuid.LOGICAL_NAME.equals(schema.name()) && placeholderUuid.equals(value));
            default:
                return false;
        }
    }

    private boolean isUnavailableArray(Schema schema, Object value) {
        switch (schema.valueSchema().type()) {
            case INT32:
                return placeholderIntArray.equals(value);
            case INT64:
                return placeholderLongArray.equals(value);
            default:
                return false;
        }
    }
}
