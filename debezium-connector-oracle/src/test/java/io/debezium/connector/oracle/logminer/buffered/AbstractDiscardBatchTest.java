/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * A mining pass that fails part-way, for example with {@code ORA-00310}, is discarded and mined again: the
 * transactions still in progress return to the state they had before the pass, and the second pass rebuilds the
 * same events. Run against each buffer type, with chunks small enough that the cut falls into a sealed chunk.
 *
 * @author Chris Cranford
 */
public abstract class AbstractDiscardBatchTest {

    private static final TableId TABLE = TableId.parse("ORCLPDB1.DEBEZIUM.CUSTOMERS");
    private static final Instant CHANGE_TIME = Instant.now();
    private static final Scn SCN = Scn.valueOf(100L);
    private static final String ROW_ID = "AAAAAAAAAAAAAAAAAB";
    private static final String UNDONE_ROW_ID = "AAAAAAAAAAAAAAAAAC";

    private CacheProvider cacheProvider;
    private LogMinerTransactionCache cache;

    @BeforeEach
    void beforeEach() {
        // About 100 bytes per event, so a chunk holds two
        cacheProvider = getCacheProvider(Configuration.create().with(OracleConnectorConfig.LOG_MINING_BUFFER_CHUNK_SIZE, 256));
        cache = cacheProvider.getTransactionCache();
    }

    @AfterEach
    void afterEach() throws Exception {
        if (cacheProvider != null) {
            cacheProvider.close();
            cacheProvider = null;
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldDiscardWhatTheFailedPassAddedAndMineItAgain() throws Exception {
        // The state before the pass that fails
        final Transaction first = transaction("1");
        final Transaction second = transaction("2");
        add(first, insert(1));
        add(second, insert(2));
        assertThat(cache.getTransactionEvents()).isEqualTo(2);

        cache.beginBatch();
        // Enough events to seal the chunk that holds the first transaction's only event before the pass
        for (int i = 3; i <= 8; i++) {
            add(first, insert(i));
        }
        final Transaction third = transaction("3");
        add(third, insert(9));
        assertThat(cache.getTransactionEventCount(first)).isEqualTo(7);
        assertThat(cache.getTransactionEvents()).isEqualTo(9);

        assertThat(cache.discardBatch()).containsExactly(third);

        assertThat(cache.getTransactionEventCount(first)).isEqualTo(1);
        assertThat(cache.getTransactionEventCount(second)).isEqualTo(1);
        assertThat(cache.getTransactionEvents()).isEqualTo(2);
        assertThat(first.getNumberOfEvents()).isEqualTo(1);
        assertThat(redoSql(first)).containsExactly(sql(1));
        // The transaction the pass added is gone, as if the pass had never seen it
        assertThat(cache.getTransaction("3")).isNull();
        assertThat(cache.getTransactionCount()).isEqualTo(2);

        // The pass is mined again and the same rows are given the positions they had
        cache.beginBatch();
        for (int i = 3; i <= 8; i++) {
            add(first, insert(i));
        }
        final Transaction thirdAgain = transaction("3");
        add(thirdAgain, insert(9));
        cache.completeBatch();

        assertThat(cache.getTransactionEvents()).isEqualTo(9);
        assertThat(redoSql(first)).containsExactly(sql(1), sql(3), sql(4), sql(5), sql(6), sql(7), sql(8));
        assertThat(redoSql(thirdAgain)).containsExactly(sql(9));
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldKeepATransactionWithoutEventsBeforeThePass() throws Exception {
        // Its START was mined by an earlier pass, its first change by the pass that fails
        final Transaction first = transaction("1");

        cache.beginBatch();
        add(first, insert(1));
        add(first, insert(2));
        assertThat(cache.discardBatch()).isEmpty();

        assertThat(cache.getTransaction("1")).isSameAs(first);
        assertThat(cache.getTransactionEventCount(first)).isZero();
        assertThat(cache.getEventFormat(first)).isNull();
        assertThat(first.getNumberOfEvents()).isZero();

        add(first, insert(1));
        assertThat(redoSql(first)).containsExactly(sql(1));
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldRewindTheCounterOfATransactionThatIsReRead() throws Exception {
        final Transaction first = transaction("1");
        add(first, insert(1));
        add(first, insert(2));
        add(first, insert(3));
        // The previous pass ended with a re-read, so this pass replays the transaction from its first event
        cache.resetTransactionToStart(first);

        cache.beginBatch();
        // Two rows are matched by position, without an event being added, before the pass fails
        add(first, insert(1));
        add(first, insert(2));
        cache.discardBatch();

        assertThat(first.getNumberOfEvents()).isZero();
        assertThat(cache.getTransactionEventCount(first)).isEqualTo(3);

        // Mined again, the replayed rows match their positions and only the new row is added
        for (int i = 1; i <= 4; i++) {
            add(first, insert(i));
        }
        assertThat(redoSql(first)).containsExactly(sql(1), sql(2), sql(3), sql(4));
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldLeaveATransactionThePassCommittedAlone() throws Exception {
        final Transaction first = transaction("1");
        add(first, insert(1));

        cache.beginBatch();
        add(first, insert(2));
        // The pass commits the transaction before it fails: the transaction is read, removed and its events dropped
        final Transaction committed = cache.getAndRemoveTransaction("1");
        cache.removeTransactionEvents(committed);
        cache.markTransactionProcessed("1", Scn.valueOf(200L));

        cache.discardBatch();

        assertThat(cache.getTransaction("1")).isNull();
        assertThat(cache.getTransactionEvents()).isZero();
        assertThat(cache.isTransactionProcessed("1")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldRestoreTheLastEnqueuedEvent() throws Exception {
        transaction("1");
        final LogMinerEvent beforePass = insert(1);
        cache.putLastEnqueuedEvent("1", beforePass);

        cache.beginBatch();
        // An INTERNAL row takes the last enqueued event, and the next row replaces it
        cache.removeLastEnqueuedEvent("1");
        cache.putLastEnqueuedEvent("1", insert(2));
        transaction("2");
        cache.putLastEnqueuedEvent("2", insert(3));
        cache.discardBatch();

        assertThat(cache.removeLastEnqueuedEvent("1")).isSameAs(beforePass);
        assertThat(cache.removeLastEnqueuedEvent("2")).isNull();
        assertThat(cache.getTransaction("2")).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldKeepEverythingWhenThePassCompletes() throws Exception {
        final Transaction first = transaction("1");
        cache.beginBatch();
        add(first, insert(1));
        cache.completeBatch();

        cache.discardBatch();

        assertThat(cache.getTransactionEventCount(first)).isEqualTo(1);
        assertThat(cache.getTransactionEvents()).isEqualTo(1);
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldKeepTheUndoneRowsThatAPassDidNotUndo() throws Exception {
        final Transaction first = transaction("1");
        add(first, event(EventType.INSERT, false, UNDONE_ROW_ID, sql(1)));

        // The pass undoes the change from before it, then fails
        cache.beginBatch();
        add(first, event(EventType.DELETE, true, UNDONE_ROW_ID, null));
        cache.discardBatch();

        // Nothing undoes the insert any more, so it is supplied at commit
        final List<String> rowIds = new ArrayList<>();
        cache.forEachEventFiltered(first, PartialRollbackFilter.forTransaction(cache, first), event -> rowIds.add(event.getRowIdAsString()));
        assertThat(rowIds).containsExactly(UNDONE_ROW_ID);
    }

    private Transaction transaction(String transactionId) {
        final Transaction transaction = new Transaction(transactionId, SCN, CHANGE_TIME, "DEBEZIUM", 1, "client");
        cache.addTransaction(transaction);
        return transaction;
    }

    private void add(Transaction transaction, LogMinerEvent event) {
        cache.addTransactionEvent(transaction, transaction.getNextEventId(), event);
    }

    private List<String> redoSql(Transaction transaction) throws InterruptedException {
        final List<String> redoSql = new ArrayList<>();
        cache.forEachEvent(transaction, event -> redoSql.add(((LogMinerRedoEvent) event).getRedoSql()));
        return redoSql;
    }

    private static LogMinerRedoEvent insert(int number) {
        return event(EventType.INSERT, false, ROW_ID, sql(number));
    }

    private static String sql(int number) {
        return "insert into \"DEBEZIUM\".\"CUSTOMERS\"(\"ID\",\"NAME\") values ('" + number + "','a name that is long enough');";
    }

    private static LogMinerRedoEvent event(EventType eventType, boolean rollback, String rowId, String redoSql) {
        return LogMinerRedoEvent.of(eventType, SCN, TABLE, rowId, "0x000abc.00000def.0010", CHANGE_TIME, "CUSTOMERS", "USERS", redoSql, 0, null,
                1L, 70_123L, 70_124L, 1, rollback);
    }

    protected abstract CacheProvider getCacheProvider(Configuration.Builder config);
}
