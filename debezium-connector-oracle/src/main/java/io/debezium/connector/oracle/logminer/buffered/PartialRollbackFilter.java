/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.function.IntPredicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.util.Loggings;

/**
 * A filter of event positions that leaves out the events of a transaction that its partial rollbacks, the
 * rollbacks to a savepoint, undo; the rollback events themselves are accepted. It is meant to be passed to
 * {@link LogMinerTransactionCache#forEachEventFiltered} at commit time.
 * <p>
 * The undone events are resolved from the transaction's {@link EventMetadataColumns}. The rollback rows are
 * visited in order, and each walks backward over the events that the rollback rows before it have not already
 * undone; the events from the matched change up to the run of rollback rows that ends at the visited one are
 * marked. Because the undo is resolved at commit time rather than as each rollback row is read, nothing is ever
 * removed from an open transaction.
 *
 * @author Chris Cranford
 */
public final class PartialRollbackFilter implements IntPredicate {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartialRollbackFilter.class);

    private static final int NONE = -1;
    private static final IntPredicate ACCEPT_ALL = position -> true;

    private final String transactionId;
    private final EventMetadataColumns tx;
    private final BitSet skipped;

    // The rollback row being resolved, used by the warnings
    private LogMinerEvent marker;

    private PartialRollbackFilter(String transactionId, EventMetadataColumns metadata) {
        this.transactionId = transactionId;
        this.tx = metadata;
        this.skipped = new BitSet(metadata.count());
    }

    /**
     * Creates the filter of a transaction's event positions. A transaction without rollback events accepts
     * every position without reading the cache; otherwise the transaction's events are read once to collect
     * the metadata from which the undone events are resolved.
     *
     * @param cache the transaction cache, should not be {@code null}
     * @param transaction the transaction, should not be {@code null}
     * @param <T> the transaction type
     * @return the filter, accepting the positions of the events to supply, never {@code null}
     * @throws InterruptedException thrown if the thread is interrupted
     */
    public static <T extends Transaction> IntPredicate forTransaction(LogMinerTransactionCache<T> cache, T transaction) throws InterruptedException {
        if (!cache.hasRollbackEvents(transaction)) {
            return ACCEPT_ALL;
        }

        // The caches do not keep the events' metadata yet, so it is collected from a first read of the
        // transaction and held only while the transaction commits. Once a cache maintains the metadata
        // as events are added, it can be taken from the cache and this read goes away. Until then, caches
        // that serialize events, such as Ehcache and Infinispan, unmarshal the events of a transaction with
        // rollback events twice at commit, here and again when they are dispatched; only the undone events,
        // which are not dispatched, are unmarshalled once.
        final EventMetadataColumns metadata = new EventMetadataColumns(cache.getTransactionEventCount(transaction));
        final Map<Integer, LogMinerEvent> rollbackEvents = new HashMap<>();
        cache.forEachEvent(transaction, event -> {
            final int id = metadata.append(event);
            if (event.isRollbackFlag()) {
                rollbackEvents.put(id, event);
            }
            return true;
        });

        final PartialRollbackFilter filter = new PartialRollbackFilter(transaction.getTransactionId(), metadata);
        for (int id = 0; id < metadata.count(); id++) {
            if (metadata.isRollback(id)) {
                filter.marker = rollbackEvents.get(id);
                filter.skipRolledBackRange(id);
            }
        }

        return filter;
    }

    @Override
    public boolean test(int position) {
        return !skipped.get(position);
    }

    /**
     * @return the position of the nearest event before {@code id} that an earlier rollback row has not undone, or {@code -1}
     */
    private int previousLive(int id) {
        return skipped.previousClearBit(id - 1);
    }

    /**
     * Marks the events that the rollback row at {@code markerId} undoes, from the matched change up to, and
     * excluding, the first rollback row of the run that ends at it.
     */
    private void skipRolledBackRange(int markerId) {
        // INSERT/UPDATE statements containing LOB/XML columns are stored in the cache as a sequence:
        // 1. (optional) INSERT or UPDATE with an empty ROW_ID, containing regular column values and initial LOB/XML column values
        // 2. (optional) LOB operation groups with an empty ROW_ID, one group per out-of-line LOB value:
        // 2.1. SELECT_LOB_LOCATOR + one or more LOB_WRITE (optional LOB_TRIM is not stored) or
        // 2.2. EXTENDED_STRING_BEGIN + one or more EXTENDED_STRING_WRITE (EXTENDED_STRING_END is not stored)
        // 3. (optional) XML operation groups with an empty ROW_ID, one group per out-of-line XML value:
        // 3.1. XML_BEGIN + one or more XML_WRITE + XML_END
        // 4. Final operation with a real ROW_ID: UPDATE containing inline LOB/XML values or INTERNAL with SEQUENCE# > 1
        //
        // INSERT, UPDATE, SELECT_LOB_LOCATOR and EXTENDED_STRING_BEGIN of the same statement share the same RS_ID.
        //
        // When out-of-line LOB and XML values are inserted/updated in one statement, the final INTERNAL event has SEQUENCE# = 1.
        // When XML values are updated without others in a statement, the first XML_BEGIN event has SEQUENCE# > 1.
        //
        // DBMS_LOB procedures are stored in the cache as:
        // 1. SELECT_LOB_LOCATOR with a real ROW_ID
        // 2. one or more LOB_WRITE/LOB_ERASE (LOB_TRIM is not stored) with a real or empty ROW_ID
        // 3. INTERNAL marker row with a real ROW_ID and the table, followed by the INTERNAL row-piece update
        // with a real ROW_ID and no table; with lob.enabled=false both are stored, and they are the only
        // trace of the procedure, otherwise only the marker row is stored
        final int rollbackEvent = markerId;
        final EventType rollbackType = tx.eventType(rollbackEvent);
        int end = rollbackEvent;
        int cursor = previousLive(rollbackEvent);
        int rolledBackEntry = NONE;
        int lobStartEntry = NONE;
        boolean lobStmt = false;

        while (cursor >= 0) {
            final int entry = cursor;
            cursor = previousLive(cursor);

            final EventType eventType = tx.eventType(entry);
            if (tx.isRollback(entry)) {
                end = entry;
                continue;
            }
            else if (tx.tableId(entry) != null && !tx.sameTable(entry, rollbackEvent)) {
                logCannotApplyRollbackToSavepointWarning("TABLE_NAME", tx.tableId(entry));
                return;
            }
            else if (tx.sameRowId(entry, rollbackEvent)) {
                if (eventType == EventType.INSERT && rollbackType == EventType.DELETE) {
                    skipped.set(entry, end);
                    return;
                }
                else if (eventType == EventType.DELETE && rollbackType == EventType.INSERT) {
                    skipped.set(entry, end);
                    return;
                }
                else if (eventType == EventType.SELECT_LOB_LOCATOR && rollbackType == EventType.UPDATE) {
                    logUnexpectedEventBeforeRollbackWarning("OPERATION", eventType);
                    skipped.set(entry, end);
                    return;
                }
                else if ((eventType == EventType.LOB_WRITE || eventType == EventType.LOB_TRIM || eventType == EventType.LOB_ERASE)
                        && rollbackType == EventType.UPDATE) {
                    logUnexpectedEventBeforeRollbackWarning("OPERATION", eventType);
                    lobStmt = true;
                    break;
                }
                else if ((eventType == EventType.UPDATE || eventType == EventType.INTERNAL)
                        && (rollbackType == EventType.DELETE || rollbackType == EventType.UPDATE)) {
                    rolledBackEntry = entry;
                    lobStmt = eventType == EventType.INTERNAL && rollbackType == EventType.UPDATE;
                    break;
                }
                logCannotApplyRollbackToSavepointWarning(eventType);
                return;
            }
            else if (tx.hasEmptyRowId(entry)) {
                logUnexpectedEventBeforeRollbackWarning("ROW_ID", tx.rowIdAsString(entry));
                if (eventType == EventType.INSERT) {
                    if (rollbackType == EventType.DELETE) {
                        skipped.set(entry, end);
                        return;
                    }
                    logCannotApplyRollbackToSavepointWarning(eventType);
                    return;
                }
                else if (eventType == EventType.UPDATE) {
                    if (rollbackType == EventType.UPDATE) {
                        skipped.set(entry, end);
                        return;
                    }
                    logCannotApplyRollbackToSavepointWarning(eventType);
                    return;
                }
                else if (eventType == EventType.LOB_WRITE || eventType == EventType.LOB_TRIM || eventType == EventType.LOB_ERASE) {
                    lobStmt = true;
                }
                break;
            }
            else if (eventType == EventType.INSERT && rollbackType == EventType.DELETE) {
                final int row = findRowOfMultiRowInsert(entry, rollbackEvent);
                if (row != NONE) {
                    skipped.set(row);
                    return;
                }
            }
            logCannotApplyRollbackToSavepointWarning("ROW_ID", tx.rowIdAsString(entry));
            return;
        }

        while (cursor >= 0) {
            final int entry = cursor;
            cursor = previousLive(cursor);

            final EventType eventType = tx.eventType(entry);
            if (tx.tableId(entry) != null && !tx.sameTable(entry, rollbackEvent)) {
                logUnexpectedEventWithEmptyRowIdWarning("TABLE_NAME", tx.tableId(entry));
                break;
            }

            if (lobStmt) {
                if (eventType == EventType.SELECT_LOB_LOCATOR) {
                    if (tx.sameRowId(entry, rollbackEvent)) {
                        skipped.set(entry, end);
                        return;
                    }
                }
                else if (eventType == EventType.LOB_WRITE || eventType == EventType.LOB_TRIM || eventType == EventType.LOB_ERASE) {
                    if (tx.sameRowId(entry, rollbackEvent) || tx.hasEmptyRowId(entry)) {
                        continue;
                    }
                }
                else if (eventType == EventType.INTERNAL) {
                    if (tx.sameRowId(entry, rollbackEvent) && tx.tableId(entry) != null
                            && rolledBackEntry != NONE && tx.tableId(rolledBackEntry) == null) {
                        // A DBMS_LOB block ends in a marker row that carries the table, directly followed by the
                        // row-piece update that does not; the undo covers both, and with lob.enabled=false the two
                        // are all the block leaves in the cache
                        rolledBackEntry = entry;
                        continue;
                    }
                }
                else if (rolledBackEntry != NONE
                        && tx.eventType(rolledBackEntry) == EventType.INTERNAL
                        && tx.tableId(rolledBackEntry) != null) {
                    break;
                }
                lobStmt = false;
            }

            if (!tx.hasEmptyRowId(entry)) {
                break;
            }

            if (eventType == EventType.INSERT || eventType == EventType.UPDATE) {
                if (lobStartEntry != NONE && !tx.sameRsId(lobStartEntry, entry)) {
                    logUnexpectedEventWithEmptyRowIdWarning("RS_ID", tx.rsId(entry));
                    break;
                }
                else if (eventType == EventType.INSERT && rollbackType == EventType.DELETE) {
                    skipped.set(entry, end);
                    return;
                }
                else if (eventType == EventType.UPDATE && rollbackType == EventType.UPDATE) {
                    skipped.set(entry, end);
                    return;
                }
                lobStartEntry = NONE;
                logUnexpectedEventWithEmptyRowIdWarning("OPERATION", eventType);
                break;
            }
            else if (eventType == EventType.SELECT_LOB_LOCATOR || eventType == EventType.EXTENDED_STRING_BEGIN) {
                if (lobStartEntry != NONE && !tx.sameRsId(lobStartEntry, entry)) {
                    logUnexpectedEventWithEmptyRowIdWarning("RS_ID", tx.rsId(entry));
                    break;
                }
                lobStartEntry = entry;
            }
            else if (eventType == EventType.XML_BEGIN) {
                if (lobStartEntry != NONE) {
                    logUnexpectedEventWithEmptyRowIdWarning("OPERATION", eventType);
                    break;
                }
                rolledBackEntry = entry;
            }
            else if (eventType == EventType.XML_END
                    && tx.sequence(entry) == 1
                    && rolledBackEntry != NONE
                    && tx.eventType(rolledBackEntry) == EventType.XML_BEGIN
                    && tx.sequence(rolledBackEntry) > 1) {
                break;
            }
        }

        if (lobStartEntry != NONE) {
            rolledBackEntry = lobStartEntry;
        }
        else if (rolledBackEntry == NONE) {
            return;
        }

        final EventType rolledBackType = tx.eventType(rolledBackEntry);
        if ((rolledBackType == EventType.UPDATE
                || rolledBackType == EventType.SELECT_LOB_LOCATOR
                || rolledBackType == EventType.EXTENDED_STRING_BEGIN
                || rolledBackType == EventType.XML_BEGIN) && rollbackType != EventType.UPDATE) {
            logCannotApplyRollbackToSavepointWarning(rolledBackType);
            return;
        }
        skipped.set(rolledBackEntry, end);
    }

    /**
     * Finds the row an undo row reverts among the rows of a multi-row insert.
     * <p>
     * An INSERT of several rows in one statement, such as an array insert or an insert from a subquery, is a single
     * redo record, so its rows share an RS_ID. Rolling it back to a savepoint is a single undo record too, whose
     * DELETE rows come in the order the rows were inserted rather than in reverse. The row an undo row reverts is
     * then not the event directly before it, but one of the rows of the same statement further back.
     *
     * @param last the position of the last row of the statement, the event directly before the undo rows
     * @param rollbackEvent the position of the undo row
     * @return the position of the reverted row, or {@link #NONE} if it is not a row of the statement
     */
    private int findRowOfMultiRowInsert(int last, int rollbackEvent) {
        if (tx.rsId(last) == null) {
            return NONE;
        }

        for (int entry = previousLive(last); entry >= 0; entry = previousLive(entry)) {
            if (tx.isRollback(entry) || tx.eventType(entry) != EventType.INSERT || !tx.sameRsId(entry, last) || !tx.sameTable(entry, rollbackEvent)) {
                return NONE;
            }

            if (tx.sameRowId(entry, rollbackEvent)) {
                // Only this row is reverted, the rows inserted after it are reverted by the undo rows that follow
                return entry;
            }
        }
        return NONE;
    }

    private void logCannotApplyRollbackToSavepointWarning(String fieldName, Object fieldValue) {
        Loggings.logWarningAndTraceRecord(LOGGER, marker,
                "Cannot apply the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}' since the preceding event in the transaction cache has a different {} '{}'. Manual investigation is required.",
                transactionId, marker.getScn(), marker.getTableId(), marker.getRowIdAsString(), fieldName, fieldValue);
    }

    private void logCannotApplyRollbackToSavepointWarning(EventType rolledBackType) {
        Loggings.logWarningAndTraceRecord(LOGGER, marker,
                "Cannot apply the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}' since '{}' was not expected before '{}'. Manual investigation is required.",
                transactionId, marker.getScn(), marker.getTableId(), marker.getRowIdAsString(), rolledBackType, marker.getEventType());
    }

    private void logUnexpectedEventBeforeRollbackWarning(String fieldName, Object fieldValue) {
        Loggings.logWarningAndTraceRecord(LOGGER, marker,
                "An event with an unexpected {} '{}' is followed by the rollback event in transaction '{}' with SCN '{}' on table '{}' by row-id '{}'. Please enable 'log.mining.include.internal.events'.",
                fieldName, fieldValue, transactionId, marker.getScn(), marker.getTableId(), marker.getRowIdAsString());
    }

    private void logUnexpectedEventWithEmptyRowIdWarning(String fieldName, Object fieldValue) {
        Loggings.logWarningAndTraceRecord(LOGGER, marker,
                "An event with an empty ROW_ID and an unexpected {} '{}' was detected while applying the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}'. Please enable 'log.mining.include.internal.events'.",
                fieldName, fieldValue, transactionId, marker.getScn(), marker.getTableId(), marker.getRowIdAsString());
    }
}
