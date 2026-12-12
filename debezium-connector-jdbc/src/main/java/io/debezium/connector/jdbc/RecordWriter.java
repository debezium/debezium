/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import io.debezium.sink.batch.Batch;

/**
 * Interface for writing batches of records to the database.
 * Implementations may use different strategies (standard JDBC batching, UNNEST, etc.)
 *
 * @author Mario Fiore Vitale
 * @author Gaurav Miglani
 * @author rk3rn3r
 */
public interface RecordWriter {

    /**
     * Write a batch of records to the database.
     *
     * @param records the batch of records to write
     */
    void write(Batch records);

    /**
     * Record containing SQL statement and metadata.
     *
     * @param statement The SQL statement
     * @param isBatchStatement Whether the statement is a batch statement
     */
    record SqlStatementInfo(String statement, boolean isBatchStatement) {
    }
}
