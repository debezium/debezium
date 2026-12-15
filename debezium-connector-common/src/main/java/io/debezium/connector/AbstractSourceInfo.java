/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.CommonConnectorConfig;

/**
 * Common information provided by all connectors in either source field or offsets
 *
 * @author Jiri Pechanec
 */
public abstract class AbstractSourceInfo {

    public static final String DEBEZIUM_VERSION_KEY = "version";
    public static final String DEBEZIUM_CONNECTOR_KEY = "connector";
    public static final String SERVER_NAME_KEY = "name";
    public static final String TIMESTAMP_KEY = "ts_ms";
    public static final String TIMESTAMP_US_KEY = "ts_us";
    public static final String TIMESTAMP_NS_KEY = "ts_ns";
    public static final String SNAPSHOT_KEY = "snapshot";
    public static final String DATABASE_NAME_KEY = "db";
    public static final String SCHEMA_NAME_KEY = "schema";
    public static final String TABLE_NAME_KEY = "table";
    public static final String COLLECTION_NAME_KEY = "collection";
    public static final String SEQUENCE_KEY = "sequence";

    private static final ObjectMapper SEQUENCE_MAPPER = new ObjectMapper();

    private final CommonConnectorConfig config;

    protected AbstractSourceInfo(CommonConnectorConfig config) {
        this.config = config;
    }

    /**
     * Returns the schema of specific sub-types. Implementations should call
     * {@link #schemaBuilder()} to add all shared fields to their schema.
     */
    public Schema schema() {
        return config.getSourceInfoStructMaker().schema();
    }

    protected SourceInfoStructMaker<AbstractSourceInfo> structMaker() {
        return config.getSourceInfoStructMaker();
    }

    /**
     * @return timestamp of the event
     */
    protected abstract Instant timestamp();

    /**
     * @return status whether the record is from snapshot or streaming phase
     */
    protected abstract SnapshotRecord snapshot();

    /**
     * @return name of the database
     */
    protected abstract String database();

    /**
     * @return logical name of the server
     */
    protected String serverName() {
        return config.getLogicalName();
    }

    /**
     * Returns the {@code source} struct representing this source info.
     */
    public Struct struct() {
        return structMaker().struct(this);
    }

    /**
     * Returns the position of a change event in the source, formatted as a stringified JSON array.
     * <p>
     * The sequence identifies a streaming data change event within its source partition: the connector gives the event
     * the same sequence when it sends the event again after a restart, and gives different sequences to events that a
     * restart can separate. The records of one change, such as the delete and the create of a primary key change, can
     * share a sequence, and their operation tells them apart. Where the source allows it, the sequence also orders the
     * events of a partition: compared element by element, a later event never has a smaller sequence. Each connector
     * documents the elements of its sequence and whether they order the events.
     * <p>
     * The elements are strings, but they compare by the type of the value that they hold: a decimal number compares as a
     * number, so {@code "9"} is less than {@code "10"}, and a fixed-width hexadecimal value compares as a string.
     * <p>
     * The events that a snapshot reads, including an incremental snapshot, and the schema change events have no
     * sequence, whatever this method returns for them.
     * <p>
     * Note: if a source's sequence metadata contains any string values, those
     * strings must be correctly escaped before being included in the stringified
     * JSON array.
     */
    protected String sequence() {
        return null;
    };

    /**
     * Formats the elements of a sequence as a stringified JSON array of strings, see {@link #sequence()}.
     *
     * @param elements the elements, each of which becomes its string representation; a {@code null} element stays
     *            {@code null}
     * @return the sequence
     */
    protected static String sequenceOf(Object... elements) {
        final List<String> values = new ArrayList<>(elements.length);
        for (Object element : elements) {
            values.add(element == null ? null : element.toString());
        }
        try {
            return SEQUENCE_MAPPER.writeValueAsString(values);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

}
