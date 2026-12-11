/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.common;

public class DebeziumHeaders {

    public static final String DEBEZIUM_HEADER_PREFIX = "__debezium.";
    public static final String DEBEZIUM_CONTEXT_HEADER_PREFIX = DEBEZIUM_HEADER_PREFIX + "context.";
    public static final String DEBEZIUM_CONNECTOR_LOGICAL_NAME_HEADER = DEBEZIUM_CONTEXT_HEADER_PREFIX + "connectorLogicalName";
    public static final String DEBEZIUM_TASK_ID_HEADER = DEBEZIUM_CONTEXT_HEADER_PREFIX + "taskId";
    public static final String DEBEZIUM_CONNECTOR_NAME_HEADER = DEBEZIUM_CONTEXT_HEADER_PREFIX + "connectorName";
    public static final String DEBEZIUM_CONNECTOR_RUN_ID = DEBEZIUM_CONTEXT_HEADER_PREFIX + "runId";
    /**
     * The position of a streaming change event in the source, when {@code event.position.enabled} is set: an opaque value that
     * identifies the event and stays the same when the connector reads the event again after a restart.
     */
    public static final String DEBEZIUM_EVENT_POSITION_HEADER = DEBEZIUM_HEADER_PREFIX + "event.position";
}
