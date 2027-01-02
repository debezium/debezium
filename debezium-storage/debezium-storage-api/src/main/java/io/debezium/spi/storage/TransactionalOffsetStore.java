/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.spi.storage;

import io.debezium.common.annotation.Incubating;

/**
 * An {@link OffsetStore} whose writer can write the offsets in the transaction of a transactional commit participant of the
 * engine, so that the participant commits its data and the offsets together. The store still reads the offsets itself, and it
 * must read only the ones of committed transactions.
 *
 * @param <T> the type of transaction the store can join
 * @author Debezium Authors
 */
@Incubating
public interface TransactionalOffsetStore<T> extends OffsetStore {

    /**
     * @return the type of transaction the store can join; the engine fails to start if the transaction of its transactional
     *         participant is not of this type
     */
    Class<T> transactionType();

    @Override
    TransactionalOffsetStorageWriter<T> createWriter(String namespace);
}
