/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

/**
 * @author Chris Cranford
 */
public interface CacheProvider extends AutoCloseable {

    /**
     * The name for the LogMiner events cache
     */
    String EVENTS_CACHE_NAME = "events";

    /**
     * Get the transaction and transaction event cache.
     *
     * @return the transaction cache, never {@code null}
     */
    LogMinerTransactionCache getTransactionCache();

}
