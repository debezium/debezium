/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.base;

import java.io.Serial;

/**
 * Thrown when a record cannot be enqueued because the {@link ChangeEventQueue} is full and has been shut down.
 * This is not a failure, it tells the producer that the connector is stopping.
 */
public class ChangeEventQueueShutdownException extends InterruptedException {

    @Serial
    private static final long serialVersionUID = 1L;

    public ChangeEventQueueShutdownException() {
        super("ChangeEventQueue is shutting down, abandoning enqueue");
    }
}