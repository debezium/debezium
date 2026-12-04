/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for {@link CacheProvider} implementations.
 *
 * @author Chris Cranford
 */
public abstract class AbstractCacheProvider<T extends Transaction> implements CacheProvider<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractCacheProvider.class);

    /**
     * Clears whatever a previous run left in a persistent buffer. The buffer is transient: on a restart the
     * connector mines the in-flight transactions again from its offsets, with the current configuration, and
     * never reuses stored events. A stored event is only matched by its position within the transaction, and
     * which rows are stored depends on the configuration, such as the table include list, so stored events
     * cannot be safely matched with the rows a restarted connector mines. They may also have been written in
     * a format that this version cannot read.
     * <p>
     * This must be called before the transaction cache is created. The checks only read the processed
     * transactions and transactions caches, whose formats are unchanged, and the events cache is cleared
     * without reading its entries.
     *
     * @param processedTransactions the processed transactions cache, should not be {@code null}
     * @param transactions the transactions cache, should not be {@code null}
     * @param events the events cache, should not be {@code null}
     */
    protected static void clearBufferLeftByPreviousRun(LogMinerCache<String, String> processedTransactions,
                                                       LogMinerCache<String, ?> transactions,
                                                       LogMinerCache<String, ?> events) {
        if (!processedTransactions.isEmpty() || !transactions.isEmpty()) {
            LOGGER.info("Clearing the transaction buffer left by a previous run; in-flight transactions are mined again from the offsets.");
        }
        events.clear();
        transactions.clear();
        processedTransactions.clear();
    }

    @Override
    public void displayCacheStatistics() {
        LOGGER.info("Overall Cache Statistics:");
        LOGGER.info("\tTransactions        : {}", getTransactionCache().getTransactionCount());
        LOGGER.info("\tRecent Transactions : {}", getProcessedTransactionsCache().size());
        LOGGER.info("\tEvents              : {}", getTransactionCache().getTransactionEvents());
        if (!getTransactionCache().isEmpty() && LOGGER.isDebugEnabled()) {
            getTransactionCache().eventKeys(stream -> stream.forEach(eventKey -> LOGGER.debug("\t\tFound Key: {}", eventKey)));
        }
    }

}
