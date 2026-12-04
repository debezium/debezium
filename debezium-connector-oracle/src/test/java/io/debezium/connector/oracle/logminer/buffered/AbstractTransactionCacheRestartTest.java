/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Instant;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * Verifies that a transaction buffer left on disk by a previous run is cleared when the connector starts.
 *
 * @author Chris Cranford
 */
public abstract class AbstractTransactionCacheRestartTest<T extends Transaction> {

    private static final TableId TABLE = TableId.parse("db.schema.table");
    private static final Instant CHANGE_TIME = Instant.now();

    @TempDir
    protected Path dataDir;

    private CacheProvider<T> cacheProvider;

    @AfterEach
    void afterEach() throws Exception {
        closeProvider();
    }

    @Test
    @FixFor({ "debezium/dbz#3060", "debezium/dbz#2943" })
    public void shouldClearBufferLeftByPreviousRunAfterRestart() throws Exception {
        openProvider();

        final T withoutEvents = createTransaction("0a000100aa000000");
        final T withEvents = createTransaction("0a000200bb000000");
        cacheProvider.getTransactionCache().addTransaction(withoutEvents);
        cacheProvider.getTransactionCache().addTransaction(withEvents);
        cacheProvider.getTransactionCache().addTransactionEvent(withEvents, withEvents.getNextEventId(), event("1"));
        cacheProvider.getTransactionCache().addTransactionEvent(withEvents, withEvents.getNextEventId(), event("2"));
        cacheProvider.getTransactionCache().syncTransaction(withEvents);
        cacheProvider.getProcessedTransactionsCache().put("0a000300cc000000", "100");

        // Graceful stop and restart over the same persisted buffer
        closeProvider();
        openProvider();

        final LogMinerTransactionCache<T> cache = cacheProvider.getTransactionCache();
        assertThat(cache.isEmpty()).isTrue();
        assertThat(cache.getTransactionCount()).isEqualTo(0);
        assertThat(cache.getTransactionEvents()).isEqualTo(0);
        assertThat(cacheProvider.getProcessedTransactionsCache().isEmpty()).isTrue();

        // Re-mining the in-progress transaction rebuilds it from its first event
        final T transaction = createTransaction(withEvents.getTransactionId());
        cache.addTransaction(transaction);
        cache.addTransactionEvent(transaction, transaction.getNextEventId(), event("1"));
        assertThat(cache.getTransactionEventCount(transaction)).isEqualTo(1);
        assertThat(cache.getTransactionEvents()).isEqualTo(1);
    }

    protected abstract CacheProvider<T> createCacheProvider();

    protected abstract TransactionFactory<T> getTransactionFactory();

    private void openProvider() {
        cacheProvider = createCacheProvider();
    }

    private void closeProvider() throws Exception {
        if (cacheProvider != null) {
            cacheProvider.close();
            cacheProvider = null;
        }
    }

    private T createTransaction(String transactionId) {
        return getTransactionFactory().createTransaction(transactionId, Scn.ONE, CHANGE_TIME, "userName", 1, "clientId");
    }

    private static LogMinerEvent event(String rsId) {
        return new LogMinerRedoEvent(EventType.INSERT, Scn.ONE, TABLE, "AAAAAAAAAAAAAAAAAA", rsId, CHANGE_TIME,
                "TABLE", "USERS", "insert into \"SCHEMA\".\"TABLE\"(\"ID\") values ('1');", 0, null, 1L, 0L, 0L, 1, false);
    }
}
