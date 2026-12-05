/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.txmetadata.spi;

import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.pipeline.txmetadata.TransactionStructMaker;

public interface TransactionMetadataFactory {
    /**
     * Provide a {@link TransactionContext} that is used for tracking/processing transaction metadata.
     * <p>
     * Connectors call this method whenever they create a new offset context and use the returned
     * context's {@link TransactionContext#newTransactionContextFromOffsets(java.util.Map)} to restore
     * the context from the offsets, so implementations must return a new instance on each call.
     *
     * @return a new transaction context instance, never {@code null}
     */
    TransactionContext getTransactionContext();

    /**
     * Provide a {@link TransactionStructMaker} that is used to build the structs that stores transaction metadata
     *
     * @return
     */
    TransactionStructMaker getTransactionStructMaker();
}
