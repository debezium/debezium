/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.Arrays;
import java.util.BitSet;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.annotation.VisibleForTesting;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.util.Loggings;

/**
 * A filter of event positions that leaves out the events of a transaction that its partial rollbacks, the
 * rollbacks to a savepoint, undo; the rollback events themselves are accepted. It is meant to be passed to
 * {@link LogMinerTransactionCache#forEachEventFiltered} at commit time.
 * <p>
 * The undone events are resolved from the fields kept by the transaction's {@link OracleEventFormat}. The rollback rows are
 * visited in order, and each walks backward over the events that the rollback rows before it have not already
 * undone; the events from the matched change up to the run of rollback rows that ends at the visited one are
 * marked. Because the undo is resolved at commit time rather than as each rollback row is read, nothing is ever
 * removed from an open transaction.
 * <p>
 * The walks rely on how statements are laid out in the buffer. An {@code INSERT} or {@code UPDATE} with LOB or
 * XML columns is stored as the following events, in order, each step being optional except the last:
 * <ol>
 * <li>an {@code INSERT} or {@code UPDATE} with an empty row id, holding the regular column values and the
 * initial LOB and XML values;</li>
 * <li>one group per out-of-line LOB value, with an empty row id: a {@code SELECT_LOB_LOCATOR} followed by one or
 * more {@code LOB_WRITE}, or an {@code EXTENDED_STRING_BEGIN} followed by one or more {@code EXTENDED_STRING_WRITE};
 * the closing {@code LOB_TRIM} and {@code EXTENDED_STRING_END} are not stored;</li>
 * <li>one group per out-of-line XML value, with an empty row id: {@code XML_BEGIN}, one or more {@code XML_WRITE}
 * and {@code XML_END};</li>
 * <li>a final event with the real row id: an {@code UPDATE} holding the inline LOB and XML values, or an
 * {@code INTERNAL} event with a sequence greater than one.</li>
 * </ol>
 * The {@code INSERT}, {@code UPDATE}, {@code SELECT_LOB_LOCATOR} and {@code EXTENDED_STRING_BEGIN} events of one
 * statement share the same rs id. When a statement writes out-of-line LOB and XML values together, its final
 * {@code INTERNAL} event has a sequence of one; when it updates only XML values, its first {@code XML_BEGIN} has a
 * sequence greater than one.
 * <p>
 * A {@code DBMS_LOB} procedure is stored as a {@code SELECT_LOB_LOCATOR} with the real row id, then one or more
 * {@code LOB_WRITE} or {@code LOB_ERASE} with the real or an empty row id ({@code LOB_TRIM} is not stored), then an
 * {@code INTERNAL} marker row with the real row id and the table, followed by the {@code INTERNAL} row-piece update
 * with the real row id and no table. With {@code lob.enabled=false} an undo reads both {@code INTERNAL} rows, which
 * are the only trace of the procedure; otherwise it reads only the marker row. The mined {@code INTERNAL} rows are all
 * stored, and the ones an undo does not read are left out before the walks.
 *
 * @author Chris Cranford
 */
public final class PartialRollbackFilter implements IntPredicate {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartialRollbackFilter.class);
    // The logger Loggings traces the source of a warning with
    private static final Logger RECORD_LOGGER = LoggerFactory.getLogger(Loggings.class);

    private static final int NONE = -1;
    private static final IntPredicate ACCEPT_ALL = position -> true;

    private final String transactionId;
    private final OracleEventFormat tx;
    private final IntFunction<LogMinerEvent> eventLoader;
    private final BitSet skipped;

    // The stored UNSUPPORTED rows, and the ones of them without the undo flag that an undo row has been paired with
    private final BitSet unsupported;
    private final BitSet paired;

    // The rollback row being resolved, loaded from the cache only when a warning traces it
    private LogMinerEvent marker;

    // The walk of the rollback row being resolved, reset for each rollback row
    private int rollbackEvent;
    private EventType rollbackType;
    private int end;
    private int cursor;
    private int rolledBackEntry;
    private int lobStartEntry;
    private boolean lobStmt;

    // How far the rollback rows of a multi-row insert have reverted its rows
    private final MultiRowInsertCursor multiRowInsert = new MultiRowInsertCursor();

    // The rows of the multi-row insert that the walks searched last, by row id
    private final MultiRowInsertRows multiRowInsertRows = new MultiRowInsertRows();

    // The runs of rollback rows resolved so far, which a walk steps back over at once
    private final RollbackRuns runs = new RollbackRuns();

    // The event that the walk of the rollback row being resolved found before its run of rollback rows
    private int beforeRun;

    // The index-organized table changes that the walk of the rollback row being resolved stepped over
    private final SteppedOverIndexOrganizedChanges steppedOverIotChanges = new SteppedOverIndexOrganizedChanges();

    // The rollback rows resolved by a walk rather than by the cursor
    private int walks;

    // The events that the walks looked at while stepping back to the change of a rollback row
    private int steps;

    private PartialRollbackFilter(String transactionId, OracleEventFormat metadata, IntFunction<LogMinerEvent> eventLoader) {
        this.transactionId = transactionId;
        this.tx = metadata;
        this.eventLoader = eventLoader;
        this.skipped = new BitSet(metadata.count());
        this.unsupported = new BitSet(metadata.count());
        this.paired = new BitSet(metadata.count());
    }

    /**
     * Creates the filter of a transaction's event positions. A transaction without rollback events accepts
     * every position without reading the cache; otherwise the undone events are resolved from the fields that
     * the cache keeps for the transaction's events.
     *
     * @param cache the transaction cache, should not be {@code null}
     * @param transaction the transaction, should not be {@code null}
     * @param lobEnabled whether LOB columns are mined, which decides the {@code INTERNAL} rows an undo reads
     * @return the filter, accepting the positions of the events to supply, never {@code null}
     * @throws InterruptedException thrown if the thread is interrupted
     */
    public static IntPredicate forTransaction(LogMinerTransactionCache cache, Transaction transaction, boolean lobEnabled) throws InterruptedException {
        if (!cache.hasRollbackEvents(transaction)) {
            return ACCEPT_ALL;
        }

        final OracleEventFormat format = cache.getEventFormat(transaction);
        if (format == null) {
            return ACCEPT_ALL;
        }

        final PartialRollbackFilter filter = new PartialRollbackFilter(transaction.getTransactionId(), format,
                position -> cache.getTransactionEvent(transaction, position));
        filter.markUnsupportedRows();
        filter.skipAbandonedAttempts();
        filter.skipInternalEventsNotRead(lobEnabled);
        filter.skipChangesUndoneByUnsupportedRows();

        for (int id = 0; id < format.count(); id++) {
            // An INTERNAL row with the undo flag is bookkeeping, not an undo of a stored change
            if (format.isRollback(id) && !isInternal(format.eventType(id)) && format.eventType(id) != EventType.UNSUPPORTED) {
                filter.skipRolledBackRange(id);
            }
            else if (filter.isIndexOrganizedUndo(id)) {
                filter.skipIndexOrganizedChange(id);
            }
        }

        // The filter is kept while the events are dispatched, and from here on it only reads the marked positions
        filter.runs.release();
        filter.multiRowInsertRows.release();
        return filter;
    }

    /**
     * Leaves every stored {@code UNSUPPORTED} row out of the events to supply; they only serve to resolve an undo, and
     * the passes that follow never see them.
     */
    private void markUnsupportedRows() {
        for (int id = 0; id < tx.count(); id++) {
            if (tx.eventType(id) == EventType.UNSUPPORTED) {
                unsupported.set(id);
                skipped.set(id);
            }
        }
    }

    /**
     * Resolves the {@code UNSUPPORTED} rows with the undo flag. Such a row has the row id of the change it undoes, and
     * LogMiner may return it after later rows of the transaction, so the change is found by redo position rather than by
     * the order in the buffer: the live {@code UPDATE} of the same row, or the {@code UNSUPPORTED} row without the undo
     * flag of the same row, with the highest rs id below the one of the undo row. The LOB events of the same statement,
     * stored directly before that {@code UPDATE} without a row id, are left out too.
     * <p>
     * The undo row of an index-organized table carries only the data object of the overflow segment, so there the change
     * is the only live change of the same table below the undo row; with several, nothing is left out.
     * <p>
     * Nothing is left out, and a warning is logged, when the change cannot be told to be the one the row undoes: no change
     * found, or between the change and the undo row (by rs id) there is a live row of the table without a row id, or an
     * {@code INSERT} or {@code DELETE} of the row, which would mean that the undo row belongs to another statement.
     */
    private void skipChangesUndoneByUnsupportedRows() {
        for (int undo = unsupported.nextSetBit(0); undo >= 0; undo = unsupported.nextSetBit(undo + 1)) {
            if (!tx.isRollback(undo)) {
                continue;
            }
            final String undoRsId = tx.hasRsId(undo) ? tx.rsId(undo).trim() : null;
            final boolean indexOrganized = tx.hasEmptyRowLocation(undo) && tx.tableId(undo) != null;
            int found = NONE;
            int candidates = 0;
            for (int entry = tx.count() - 1; undoRsId != null && entry >= 0; entry--) {
                if (!isCandidateOfUnsupportedUndo(entry)) {
                    continue;
                }
                final boolean sameRow = indexOrganized ? tx.sameTable(entry, undo) && tx.hasEmptyRowLocation(entry)
                        : !tx.hasEmptyRowLocation(entry) && tx.sameRowId(entry, undo);
                final String rsId = tx.rsId(entry).trim();
                if (!sameRow || rsId.compareTo(undoRsId) >= 0) {
                    continue;
                }
                candidates++;
                if (found == NONE || rsId.compareTo(tx.rsId(found).trim()) > 0) {
                    found = entry;
                }
            }
            if (found == NONE || (indexOrganized && candidates != 1)) {
                LOGGER.warn("Transaction '{}': no change found for the unsupported undo row of table '{}' with row id '{}' at SCN '{}'. "
                        + "Manual investigation is required.", transactionId, tx.tableId(undo), tx.rowIdAsString(undo), tx.scn(undo));
                continue;
            }
            final int statementStart = unsupported.get(found) ? found : startOfStatement(found);
            if (hasObstacleBetween(found, statementStart, undo, undoRsId, indexOrganized)) {
                LOGGER.warn("Transaction '{}': the unsupported undo row of table '{}' with row id '{}' at SCN '{}' cannot be matched with its change, "
                        + "a row without a row id or an insert or delete of the row lies between them. Manual investigation is required.",
                        transactionId, tx.tableId(undo), tx.rowIdAsString(undo), tx.scn(undo));
                continue;
            }
            if (unsupported.get(found)) {
                // The pair of unsupported rows carries no event
                paired.set(found);
                continue;
            }
            skipped.set(statementStart, found + 1);
        }
    }

    /**
     * @return the position of the first of the events stored directly before the {@code UPDATE}, without a row id, that belong
     *         to its statement: the LOB events of an update of a LOB column
     */
    private int startOfStatement(int change) {
        int start = change;
        for (int entry = change - 1; entry >= 0 && !tx.isRollback(entry) && tx.hasEmptyRowId(entry) && tx.sameTable(entry, change); entry--) {
            final EventType type = tx.eventType(entry);
            if (type != EventType.SELECT_LOB_LOCATOR && type != EventType.LOB_WRITE && type != EventType.LOB_ERASE && type != EventType.UPDATE) {
                break;
            }
            start = entry;
        }
        return start;
    }

    /**
     * @return whether the stored event can be the change an {@code UNSUPPORTED} undo row reverts: a live {@code UPDATE}, or
     *         an {@code UNSUPPORTED} row without the undo flag that no undo row has been paired with
     */
    private boolean isCandidateOfUnsupportedUndo(int entry) {
        if (!tx.hasRsId(entry) || tx.isRollback(entry)) {
            return false;
        }
        if (unsupported.get(entry)) {
            return !paired.get(entry);
        }
        return !skipped.get(entry) && tx.eventType(entry) == EventType.UPDATE;
    }

    private boolean hasObstacleBetween(int change, int statementStart, int undo, String undoRsId, boolean indexOrganized) {
        final String changeRsId = tx.rsId(change).trim();
        for (int entry = 0; entry < tx.count(); entry++) {
            if ((entry >= statementStart && entry <= change) || entry == undo || skipped.get(entry) || tx.isRollback(entry) || !tx.hasRsId(entry)
                    || isInternal(tx.eventType(entry))) {
                continue;
            }
            final String rsId = tx.rsId(entry).trim();
            if (rsId.compareTo(changeRsId) <= 0 || rsId.compareTo(undoRsId) >= 0 || !tx.sameTable(entry, undo)) {
                continue;
            }
            if (tx.hasEmptyRowId(entry)) {
                return true;
            }
            final EventType type = tx.eventType(entry);
            if ((type == EventType.INSERT || type == EventType.DELETE) && (indexOrganized || tx.sameRowId(entry, undo))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean test(int position) {
        return !skipped.get(position);
    }

    /**
     * Leaves the {@code INTERNAL} rows that an undo does not read out of the walks. The {@code INTERNAL} rows the query
     * returns are all stored with their transaction.
     * <p>
     * A bookkeeping row is never read, and is passed over as if it were not stored: an {@code INTERNAL} row with the
     * undo flag, without a row location or with a sequence of one, and an unnamed operation 118. Any other {@code INTERNAL}
     * row is read only when it completes the event before it: an event without a row id, or an event of the same row
     * that a LOB statement ends in, which is a {@code SELECT_LOB_LOCATOR} or {@code LOB_*} row when LOB columns are
     * mined, and an {@code UPDATE} or another read {@code INTERNAL} row when they are not. An {@code INTERNAL} row that
     * is left out completes nothing, so neither does the one after it.
     *
     * @param lobEnabled whether LOB columns are mined
     */
    private void skipInternalEventsNotRead(boolean lobEnabled) {
        int previous = NONE;
        for (int id = 0; id < tx.count(); id++) {
            if (skipped.get(id)) {
                // An abandoned attempt, passed over as if it were not stored
                continue;
            }
            if (isBookkeeping(id)) {
                skipped.set(id);
            }
            else if (tx.eventType(id) != EventType.INTERNAL) {
                previous = id;
            }
            else if (previous != NONE && completes(id, previous, lobEnabled)) {
                previous = id;
            }
            else {
                skipped.set(id);
                previous = NONE;
            }
        }
    }

    private boolean isBookkeeping(int id) {
        final EventType eventType = tx.eventType(id);
        if (eventType == EventType.UNNAMED_OPCODE_118) {
            return true;
        }
        // The rows the query left out before every INTERNAL row was mined
        return eventType == EventType.INTERNAL && (tx.isRollback(id) || tx.hasEmptyRowLocation(id) || tx.sequence(id) == 1);
    }

    /**
     * Leaves out the abandoned attempts of LOB and XML statements. Oracle sometimes rolls back such a statement
     * part-way and runs it again, and LogMiner returns both attempts.
     * <p>
     * The first attempt never reaches the final event of the statement, the one with a real row location. It is closed
     * by a run of {@code INTERNAL} rows with the undo flag. Unlike the ones of an ordinary undo, these rows have no
     * undone {@code INSERT}, {@code UPDATE} or {@code DELETE} next to them.
     * <p>
     * If kept, the first attempt would be dispatched as a duplicate of a committed statement. When the statement is
     * undone by a rollback to a savepoint, the undo only reverts the second attempt, so the first would be dispatched
     * with values that were never committed.
     * <p>
     * An attempt is only left out when its re-execution follows the run. The stored events of the attempt, other than
     * the {@code INTERNAL} rows and the unnamed operation 118, must be repeated in order by the same operations on the
     * same tables. An attempt that is not repeated is kept, with a warning.
     */
    private void skipAbandonedAttempts() {
        int id = 0;
        while (id < tx.count()) {
            if (!isUndoneInternal(id)) {
                id++;
                continue;
            }

            int runEnd = id;
            while (runEnd < tx.count() && isUndoneInternal(runEnd)) {
                runEnd++;
            }

            if (!isUndoneChange(id - 1) && !isUndoneChange(runEnd)) {
                skipAbandonedAttempt(id, runEnd);
            }
            id = runEnd;
        }
    }

    private void skipAbandonedAttempt(int runStart, int runEnd) {
        // The attempt's events, walking back from the run to the event before the statement
        int attemptStart = runStart;
        int changes = 0;
        for (int entry = runStart - 1; entry >= 0 && isPartOfUnfinishedStatement(entry); entry--) {
            attemptStart = entry;
            if (!isInternal(tx.eventType(entry))) {
                changes++;
            }
            if (isStatementHead(entry)) {
                break;
            }
        }

        if (changes == 0) {
            // Only INTERNAL rows, which are never read
            return;
        }

        // Its re-execution repeats the same changes after the run
        int repeat = runEnd;
        for (int entry = attemptStart; entry < runStart; entry++) {
            if (isInternal(tx.eventType(entry))) {
                continue;
            }

            while (repeat < tx.count() && isInternal(tx.eventType(repeat))) {
                repeat++;
            }

            if (repeat == tx.count() || tx.isRollback(repeat) || tx.eventType(repeat) != tx.eventType(entry) || !tx.sameTable(repeat, entry)) {
                LOGGER.warn("A statement of transaction '{}' on table '{}' was rolled back by Oracle at SCN '{}' and is not followed by its "
                        + "re-execution, so its abandoned attempt is kept. Manual investigation is required.",
                        transactionId, tx.tableId(entry), tx.scn(runStart));
                return;
            }
            repeat++;
        }

        LOGGER.debug("Leaving out the abandoned attempt of a statement of transaction '{}' at positions {} to {}, rolled back by Oracle at SCN '{}'.",
                transactionId, attemptStart, runStart - 1, tx.scn(runStart));
        skipped.set(attemptStart, runEnd);
    }

    /**
     * @return whether the event is an {@code INTERNAL} row with the undo flag
     */
    private boolean isUndoneInternal(int id) {
        return tx.eventType(id) == EventType.INTERNAL && tx.isRollback(id);
    }

    /**
     * @return whether the position holds an {@code INSERT}, {@code UPDATE} or {@code DELETE} with the undo flag
     */
    private boolean isUndoneChange(int id) {
        if (id < 0 || id >= tx.count() || !tx.isRollback(id)) {
            return false;
        }
        final EventType eventType = tx.eventType(id);
        return eventType == EventType.INSERT || eventType == EventType.UPDATE || eventType == EventType.DELETE;
    }

    /**
     * @return whether the event can belong to a LOB or XML statement that has not reached its final event: one without a
     *         real row location and without the undo flag
     */
    private boolean isPartOfUnfinishedStatement(int id) {
        if (tx.isRollback(id) || !tx.hasEmptyRowLocation(id) || isIndexOrganizedChange(id)) {
            return false;
        }
        return switch (tx.eventType(id)) {
            case INTERNAL, UNNAMED_OPCODE_118, INSERT, UPDATE, SELECT_LOB_LOCATOR, LOB_WRITE, LOB_TRIM, LOB_ERASE, XML_BEGIN, XML_WRITE, XML_END,
                    EXTENDED_STRING_BEGIN, EXTENDED_STRING_WRITE, EXTENDED_STRING_END ->
                true;
            default -> false;
        };
    }

    /**
     * @return whether the event is the {@code INSERT} or {@code UPDATE} that a LOB or XML statement starts with
     */
    private boolean isStatementHead(int id) {
        return tx.eventType(id) == EventType.INSERT || tx.eventType(id) == EventType.UPDATE;
    }

    /**
     * @param eventType the type of a stored event
     * @return whether the event is an {@code INTERNAL} row or the unnamed operation 118, which are stored for the
     *         filter alone and carry no change of their own
     */
    static boolean isInternal(EventType eventType) {
        return eventType == EventType.INTERNAL || eventType == EventType.UNNAMED_OPCODE_118;
    }

    private boolean completes(int internal, int previous, boolean lobEnabled) {
        if (tx.hasEmptyRowId(previous)) {
            return true;
        }

        if (!tx.sameRowId(previous, internal)) {
            return false;
        }

        final EventType previousType = tx.eventType(previous);
        if (lobEnabled) {
            return previousType == EventType.SELECT_LOB_LOCATOR || isLobOperation(previousType);
        }

        return previousType == EventType.INTERNAL || previousType == EventType.UPDATE;
    }

    /**
     * @return the position of the nearest event before {@code id} that an earlier rollback row has not undone, or {@code -1}
     */
    private int previousLive(int id) {
        return skipped.previousClearBit(id - 1);
    }

    /**
     * @return the number of rollback rows that were resolved by a walk rather than by the multi-row insert cursor
     */
    @VisibleForTesting
    int walks() {
        return walks;
    }

    /**
     * @return the number of events that the walks looked at while stepping back to the change of a rollback row
     */
    @VisibleForTesting
    int steps() {
        return steps;
    }

    /**
     * Marks the events that the rollback row at {@code markerId} undoes, from the matched change up to, and
     * excluding, the first rollback row of the run that ends at it.
     */
    private void skipRolledBackRange(int markerId) {
        rollbackEvent = markerId;
        marker = null;
        rollbackType = tx.eventType(markerId);
        end = markerId;
        cursor = previousLive(markerId);
        rolledBackEntry = NONE;
        lobStartEntry = NONE;
        lobStmt = false;
        beforeRun = NONE;
        steppedOverIotChanges.clear();

        final int row = multiRowInsert.next(markerId);
        if (row != NONE) {
            skipped.set(row);
            // The rollback row directly follows the one that reverted the row before, so it joins its run
            runs.extendTo(multiRowInsert.rollback, markerId);
            multiRowInsert.moveTo(row, markerId);
            return;
        }
        multiRowInsert.reset();

        walks++;
        if (findChangeOfRow() && extendOverStatement()) {
            skipRolledBackStatement();
        }

        steppedOverIotChanges.skipIfWalkMarked();

        // The walk stepped back over every rollback row between the first of the run and this one
        runs.push(end, markerId, beforeRun == NONE ? end - 1 : beforeRun);
    }

    /**
     * Steps back from the rollback row, over the rollback rows directly before it, to the change it undoes:
     * an event of the same row, or one with an empty row id that starts the statement.
     *
     * @return {@code true} if the walk goes on over the rest of the statement, {@code false} if it is resolved
     */
    private boolean findChangeOfRow() {
        while (cursor >= 0) {
            final int entry = cursor;
            cursor = previousLive(cursor);

            steps++;
            final EventType eventType = tx.eventType(entry);
            if (tx.isRollback(entry)) {
                if (runs.endsAt(entry)) {
                    // The rollback rows of a resolved run are stepped over at once, a walk per rollback row over
                    // all the rollback rows before it would make a run of n rollback rows quadratic
                    end = runs.start();
                    cursor = skipped.previousClearBit(runs.before());
                    runs.pop();
                }
                else {
                    runs.clear();
                    end = entry;
                }
                continue;
            }
            if (beforeRun == NONE) {
                beforeRun = entry;
            }

            if (isIndexOrganizedChange(entry)) {
                // Never the change a DML undo row reverts; it is after the savepoint, so it is undone with the change
                // the walk finds, see skipRolledBackRange
                steppedOverIotChanges.add(entry);
                continue;
            }
            else if (isOtherTable(entry)) {
                logCannotApplyRollbackToSavepointWarning("TABLE_NAME", tx.tableId(entry));
                return false;
            }
            else if (tx.sameRowId(entry, rollbackEvent)) {
                if (isInverse(eventType, rollbackType)) {
                    skipped.set(entry, end);
                    return false;
                }
                else if (eventType == EventType.SELECT_LOB_LOCATOR && rollbackType == EventType.UPDATE) {
                    logUnexpectedEventBeforeRollbackWarning("OPERATION", eventType);
                    skipped.set(entry, end);
                    return false;
                }
                else if (isLobOperation(eventType) && rollbackType == EventType.UPDATE) {
                    logUnexpectedEventBeforeRollbackWarning("OPERATION", eventType);
                    lobStmt = true;
                    return true;
                }
                else if ((eventType == EventType.UPDATE || eventType == EventType.INTERNAL)
                        && (rollbackType == EventType.DELETE || rollbackType == EventType.UPDATE)) {
                    rolledBackEntry = entry;
                    lobStmt = eventType == EventType.INTERNAL && rollbackType == EventType.UPDATE;
                    return true;
                }
                logCannotApplyRollbackToSavepointWarning(eventType);
                return false;
            }
            else if (tx.hasEmptyRowId(entry)) {
                logUnexpectedEventBeforeRollbackWarning("ROW_ID", tx.rowIdAsString(entry));
                if (eventType == EventType.INSERT) {
                    if (rollbackType == EventType.DELETE) {
                        skipped.set(entry, end);
                        return false;
                    }
                    logCannotApplyRollbackToSavepointWarning(eventType);
                    return false;
                }
                else if (eventType == EventType.UPDATE) {
                    if (rollbackType == EventType.UPDATE) {
                        skipped.set(entry, end);
                        return false;
                    }
                    logCannotApplyRollbackToSavepointWarning(eventType);
                    return false;
                }
                else if (isLobOperation(eventType)) {
                    lobStmt = true;
                }
                return true;
            }
            else if (eventType == EventType.INSERT && rollbackType == EventType.DELETE) {
                final int row = findRowOfMultiRowInsert(entry);
                if (row != NONE) {
                    skipped.set(row);
                    multiRowInsert.moveTo(row, rollbackEvent);
                    return false;
                }
            }
            logCannotApplyRollbackToSavepointWarning("ROW_ID", tx.rowIdAsString(entry));
            return false;
        }
        return true;
    }

    /**
     * Finds the row the rollback row reverts among the rows of a multi-row insert.
     * <p>
     * An INSERT of several rows in one statement, such as an array insert or an insert from a subquery, is a single
     * redo record, so its rows share an RS_ID. Rolling it back to a savepoint is a single undo record too, whose
     * DELETE rows come in the order the rows were inserted rather than in reverse. The row a rollback row reverts is
     * then not the event directly before it, but one of the rows of the same statement further back.
     *
     * @param last the position of the last row of the statement, the event directly before the rollback rows
     * @return the position of the reverted row, or {@link #NONE} if it is not a row of the statement
     */
    private int findRowOfMultiRowInsert(int last) {
        if (!tx.hasRsId(last)) {
            return NONE;
        }

        if (multiRowInsertRows.covers(last)) {
            final int row = multiRowInsertRows.find(last);
            if (row != MultiRowInsertRows.STALE) {
                return row;
            }
        }
        else if (!multiRowInsertRows.searchedBefore(last)) {
            // Most statements are searched once, by the first rollback row that reverts one of their rows
            for (int entry = previousLive(last); entry >= 0 && isRowOfMultiRowInsert(entry, last); entry = previousLive(entry)) {
                steps++;
                if (tx.sameRowId(entry, rollbackEvent)) {
                    // Only this row is reverted, the rows inserted after it are reverted by the rollback rows that follow
                    return entry;
                }
            }
            return NONE;
        }

        // A statement that is searched again is searched by row id from here on, a search over its rows per rollback
        // row would make n rollback rows that revert none of its m rows cost n times m
        multiRowInsertRows.collect(last);
        return multiRowInsertRows.find(last);
    }

    /**
     * @return whether the event is a live row of the multi-row insert that ends at {@code last}, on the table of the
     *         rollback row
     */
    private boolean isRowOfMultiRowInsert(int entry, int last) {
        return !tx.isRollback(entry) && tx.eventType(entry) == EventType.INSERT && tx.sameRsId(entry, last) && tx.sameTable(entry, rollbackEvent);
    }

    /**
     * Steps back over the LOB, extended string and XML groups of the statement whose last event was found.
     *
     * @return {@code true} if the statement's first event is to be checked, {@code false} if it is resolved
     */
    private boolean extendOverStatement() {
        while (cursor >= 0) {
            final int entry = cursor;
            cursor = previousLive(cursor);

            final EventType eventType = tx.eventType(entry);
            if (isOtherTable(entry)) {
                logUnexpectedEventWithEmptyRowIdWarning("TABLE_NAME", tx.tableId(entry));
                return true;
            }

            if (lobStmt) {
                if (eventType == EventType.SELECT_LOB_LOCATOR) {
                    if (tx.sameRowId(entry, rollbackEvent)) {
                        skipped.set(entry, end);
                        return false;
                    }
                }
                else if (isLobOperation(eventType)) {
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
                    return true;
                }
                lobStmt = false;
            }

            if (!tx.hasEmptyRowId(entry)) {
                return true;
            }

            if (eventType == EventType.INSERT || eventType == EventType.UPDATE) {
                if (lobStartEntry != NONE && !tx.sameRsId(lobStartEntry, entry)) {
                    logUnexpectedEventWithEmptyRowIdWarning("RS_ID", tx.rsId(entry));
                    return true;
                }
                else if (eventType == EventType.INSERT && rollbackType == EventType.DELETE) {
                    skipped.set(entry, end);
                    return false;
                }
                else if (eventType == EventType.UPDATE && rollbackType == EventType.UPDATE) {
                    skipped.set(entry, end);
                    return false;
                }
                lobStartEntry = NONE;
                logUnexpectedEventWithEmptyRowIdWarning("OPERATION", eventType);
                return true;
            }
            else if (eventType == EventType.SELECT_LOB_LOCATOR || eventType == EventType.EXTENDED_STRING_BEGIN) {
                if (lobStartEntry != NONE && !tx.sameRsId(lobStartEntry, entry)) {
                    logUnexpectedEventWithEmptyRowIdWarning("RS_ID", tx.rsId(entry));
                    return true;
                }
                lobStartEntry = entry;
            }
            else if (eventType == EventType.XML_BEGIN) {
                if (lobStartEntry != NONE) {
                    logUnexpectedEventWithEmptyRowIdWarning("OPERATION", eventType);
                    return true;
                }
                rolledBackEntry = entry;
            }
            else if (eventType == EventType.XML_END
                    && tx.sequence(entry) == 1
                    && rolledBackEntry != NONE
                    && tx.eventType(rolledBackEntry) == EventType.XML_BEGIN
                    && tx.sequence(rolledBackEntry) > 1) {
                return true;
            }
        }
        return true;
    }

    /**
     * Marks the statement found by the walk, unless its first event cannot be undone by the rollback row's operation.
     */
    private void skipRolledBackStatement() {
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
     * @return whether the event is a change of an index-organized table: its row id carries only the data object
     *         number of the table, without a row location
     */
    private boolean isIndexOrganizedChange(int id) {
        final EventType eventType = tx.eventType(id);
        return (eventType == EventType.INSERT || eventType == EventType.UPDATE || eventType == EventType.DELETE)
                && !tx.isRollback(id) && tx.tableId(id) != null && !tx.hasEmptyRowId(id) && tx.hasEmptyRowLocation(id);
    }

    /**
     * @return whether the event is an {@code INTERNAL} undo row that can revert an index-organized table change
     */
    private boolean isIndexOrganizedUndo(int id) {
        return tx.eventType(id) == EventType.INTERNAL && tx.isRollback(id) && !tx.hasEmptyRowId(id) && tx.hasEmptyRowLocation(id);
    }

    /**
     * Marks the latest live {@code INSERT} or {@code DELETE} of the index-organized table whose placeholder row id the
     * undo row carries. Undo rows come in reverse change order, and an {@code UPDATE} of such a table has no undo row.
     */
    private void skipIndexOrganizedChange(int undoId) {
        for (int entry = previousLive(undoId); entry >= 0; entry = previousLive(entry)) {
            if (tx.sameRowId(entry, undoId) && isIndexOrganizedChange(entry) && tx.eventType(entry) != EventType.UPDATE) {
                skipped.set(entry);
                return;
            }
        }
    }

    /**
     * @return whether the event is of another table than the rollback row; an event without a table, such as the
     *         row-piece update of an out-of-line LOB statement, is of no other table
     */
    private boolean isOtherTable(int entry) {
        return tx.tableId(entry) != null && !tx.sameTable(entry, rollbackEvent);
    }

    /**
     * @return whether a rollback row of {@code rollbackType} undoes a change of {@code eventType} by itself
     */
    private static boolean isInverse(EventType eventType, EventType rollbackType) {
        return (eventType == EventType.INSERT && rollbackType == EventType.DELETE)
                || (eventType == EventType.DELETE && rollbackType == EventType.INSERT);
    }

    private static boolean isLobOperation(EventType eventType) {
        return eventType == EventType.LOB_WRITE || eventType == EventType.LOB_TRIM || eventType == EventType.LOB_ERASE;
    }

    private void logCannotApplyRollbackToSavepointWarning(String fieldName, Object fieldValue) {
        warn("Cannot apply the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}' since the preceding event in the transaction cache has a different {} '{}'. Manual investigation is required.",
                transactionId, tx.scn(rollbackEvent), tx.tableId(rollbackEvent), tx.rowIdAsString(rollbackEvent), fieldName, fieldValue);
    }

    private void logCannotApplyRollbackToSavepointWarning(EventType rolledBackType) {
        warn("Cannot apply the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}' since '{}' was not expected before '{}'. Manual investigation is required.",
                transactionId, tx.scn(rollbackEvent), tx.tableId(rollbackEvent), tx.rowIdAsString(rollbackEvent), rolledBackType, rollbackType);
    }

    private void logUnexpectedEventBeforeRollbackWarning(String fieldName, Object fieldValue) {
        warn("An event with an unexpected {} '{}' is followed by the rollback event in transaction '{}' with SCN '{}' on table '{}' by row-id '{}'. The INTERNAL events of the transaction may be missing.",
                fieldName, fieldValue, transactionId, tx.scn(rollbackEvent), tx.tableId(rollbackEvent), tx.rowIdAsString(rollbackEvent));
    }

    private void logUnexpectedEventWithEmptyRowIdWarning(String fieldName, Object fieldValue) {
        warn("An event with an empty ROW_ID and an unexpected {} '{}' was detected while applying the undo change in transaction '{}' with SCN '{}' on table '{}' by row-id '{}'. The INTERNAL events of the transaction may be missing.",
                fieldName, fieldValue, transactionId, tx.scn(rollbackEvent), tx.tableId(rollbackEvent), tx.rowIdAsString(rollbackEvent));
    }

    /**
     * Logs a warning about the rollback row being resolved; the row itself is only loaded from the cache when it is
     * traced as the source of the warning.
     */
    private void warn(String message, Object... arguments) {
        // Only load the rollback row when Loggings traces it, since reading it from a sealed chunk
        // decompresses the whole chunk.
        if (RECORD_LOGGER.isTraceEnabled()) {
            Loggings.logWarningAndTraceRecord(LOGGER, marker(), message, arguments);
        }
        else {
            LOGGER.warn(message, arguments);
        }
    }

    private LogMinerEvent marker() {
        if (marker == null) {
            marker = eventLoader.apply(rollbackEvent);
        }
        return marker;
    }

    /**
     * The runs of rollback rows that have been resolved, in the order of their positions.
     * <p>
     * A run is a sequence of rollback rows with no live event between them. The walk of a rollback row first steps back
     * over the rollback rows before it, which are a run that the walks of those rows have already stepped over. Each
     * run keeps the position of its first rollback row, where the events that its rows undo end, and the position of
     * the event that was found before it, so the next walk steps over the whole run at once.
     * <p>
     * The events between two runs can all be undone later, which leaves the two as one run. The events a walk marks
     * always end at the run of its rollback row, so only the last two runs can become one, and the walk that steps over
     * the last run then reaches the last rollback row of the one before it.
     */
    private final class RollbackRuns {

        private int[] starts = new int[8];
        private int[] ends = new int[8];
        private int[] befores = new int[8];
        private int size;

        /**
         * @param position the position of a rollback row
         * @return whether the last run ends at the rollback row and its first rollback row is still live
         */
        boolean endsAt(int position) {
            return size > 0 && ends[size - 1] == position && !skipped.get(starts[size - 1]);
        }

        /**
         * @return the position of the first rollback row of the last run
         */
        int start() {
            return starts[size - 1];
        }

        /**
         * @return a position at or after the nearest live event before the last run, with only skipped events and
         *         the run's own rollback rows between them
         */
        int before() {
            return befores[size - 1];
        }

        void pop() {
            size--;
        }

        void clear() {
            size = 0;
        }

        void release() {
            size = 0;
            starts = null;
            ends = null;
            befores = null;
        }

        void push(int start, int end, int before) {
            if (size == starts.length) {
                starts = Arrays.copyOf(starts, size * 2);
                ends = Arrays.copyOf(ends, size * 2);
                befores = Arrays.copyOf(befores, size * 2);
            }
            starts[size] = start;
            ends[size] = end;
            befores[size] = before;
            size++;
        }

        /**
         * Adds a rollback row to the last run if it ends at the rollback row directly before it, or starts a new run.
         */
        void extendTo(int previousRollback, int rollback) {
            if (endsAt(previousRollback)) {
                ends[size - 1] = rollback;
            }
            else {
                // Not expected
                // The rollback row directly before was resolved and so ended a run; without one the walks step over
                // the rollback rows one by one.
                clear();
                push(rollback, rollback, rollback - 1);
            }
        }
    }

    /**
     * The rows of a multi-row insert by row id, collected when the statement is searched a second time.
     * <p>
     * The rows are the ones a search from the last row of the statement would look at: the live events before it, down
     * to the first that is not an insert of the same table and RS_ID. Events are only ever marked, never restored, so
     * as long as that first event is live, a later search looks at no row that was not collected. A row id that was
     * not collected is then not a row of the statement. A collected row can have been marked since, and so can the
     * last row of the statement, which leaves a row before it as the last one; a row that is no longer one a search
     * would look at is {@link #STALE}, and the rows are collected again.
     * <p>
     * The rows are kept as a hash table of their positions alone, since the row ids are read from the fields of the
     * transaction's events. A row id is found by probing from the slot of its hash to the first empty one.
     */
    private final class MultiRowInsertRows {

        static final int STALE = -2;

        private static final int INITIAL_CAPACITY = 16;

        // The positions of the rows, NONE in an empty slot; the length is a power of two and at least twice the rows
        private int[] slots;
        private int count;
        // The last row of the statement when its rows were collected, and the event that ended the collection
        private int last = NONE;
        private int stop = NONE;
        // The last row of the statement that was searched without collecting its rows
        private int searched = NONE;

        /**
         * @param last the position of the last live row of a statement
         * @return whether the collected rows are the ones a search from that row would look at
         */
        boolean covers(int last) {
            if (slots == null || last > this.last || (stop != NONE && skipped.get(stop)) || !tx.sameTable(this.last, rollbackEvent)) {
                return false;
            }
            return last == this.last || slots[slotOf(last)] == last;
        }

        /**
         * @return whether the statement that ends at {@code last} was already searched, which is remembered if not
         */
        boolean searchedBefore(int last) {
            if (searched == last) {
                return true;
            }
            searched = last;
            return false;
        }

        /**
         * @param last the position of the last live row of the statement
         * @return the position of the row that the rollback row reverts, {@link #NONE} if it is not a row of the
         *         statement, or {@link #STALE} if the rows have to be collected again
         */
        int find(int last) {
            final int row = slots[slotOf(rollbackEvent)];
            if (row == NONE) {
                return NONE;
            }
            // A row id that is collected twice is kept for the row nearest to the rollback row, as a search finds it
            return row >= last || skipped.get(row) ? STALE : row;
        }

        void collect(int last) {
            slots = new int[INITIAL_CAPACITY];
            Arrays.fill(slots, NONE);
            count = 0;
            this.last = last;
            int entry = previousLive(last);
            while (entry >= 0 && isRowOfMultiRowInsert(entry, last)) {
                steps++;
                add(entry);
                entry = previousLive(entry);
            }
            stop = entry;
        }

        void release() {
            slots = null;
        }

        private void add(int row) {
            final int slot = slotOf(row);
            if (slots[slot] != NONE) {
                // The row id of a row nearer to the rollback row
                return;
            }
            slots[slot] = row;
            if (++count * 2 > slots.length) {
                final int[] rows = slots;
                slots = new int[rows.length * 2];
                Arrays.fill(slots, NONE);
                for (int collected : rows) {
                    if (collected != NONE) {
                        slots[slotOf(collected)] = collected;
                    }
                }
            }
        }

        /**
         * @param id the position of an event
         * @return the slot that holds the row with the row id of the event, or the empty slot where it would be
         */
        private int slotOf(int id) {
            final int mask = slots.length - 1;
            int slot = tx.rowIdHash(id) & mask;
            while (slots[slot] != NONE && !tx.sameRowId(slots[slot], id)) {
                slot = (slot + 1) & mask;
            }
            return slot;
        }
    }

    /**
     * The changes of index-organized tables that the walk of a rollback row stepped over.
     * <p>
     * A DML rollback row never reverts such a change, whose undo is an {@code INTERNAL} row, so the walk steps over it.
     * When the walk then finds the change it reverts, the stepped over changes were made after it, within the same
     * savepoint, and are undone as well. They are skipped on their own rather than by the range the walk marks, which
     * ends at the run of rollback rows nearest to the change and can end before them.
     */
    private final class SteppedOverIndexOrganizedChanges {

        private int[] positions = new int[4];
        private int count;
        // The number of skipped events before the walk stepped over the first change, as the walk marks nothing before
        private int skippedBefore;

        void clear() {
            count = 0;
        }

        void add(int position) {
            if (count == 0) {
                skippedBefore = skipped.cardinality();
            }
            else if (count == positions.length) {
                positions = Arrays.copyOf(positions, count * 2);
            }
            positions[count++] = position;
        }

        /**
         * Skips the stepped over changes if the walk found the change of its rollback row and marked it.
         */
        void skipIfWalkMarked() {
            if (count > 0 && skipped.cardinality() > skippedBefore) {
                for (int i = 0; i < count; i++) {
                    skipped.set(positions[i]);
                }
            }
        }
    }

    /**
     * The row of a multi-row insert that the last rollback row reverted.
     * <p>
     * The rollback rows of a multi-row insert revert its rows in the order they were inserted, so the rollback row
     * directly after one that reverted a row reverts the next row of the statement that is still live. A walk would
     * reach the same row, after stepping back over the rollback rows and then over the rows of the statement that
     * the walk of an earlier rollback row already found to be inserts of the same table and RS_ID. Checking that one
     * row instead makes the undo of an n-row statement linear rather than quadratic.
     */
    private final class MultiRowInsertCursor {

        private int row = NONE;
        private int rollback = NONE;

        /**
         * @param rollbackEvent the position of the rollback row being resolved
         * @return the position of the next row of the statement if the rollback row reverts it, or {@link #NONE} if
         *         the rollback row needs a walk
         */
        int next(int rollbackEvent) {
            if (rollback == NONE || tx.eventType(rollbackEvent) != EventType.DELETE || previousLive(rollbackEvent) != rollback) {
                return NONE;
            }

            final int next = skipped.nextClearBit(row + 1);
            if (tx.isRollback(next) || tx.eventType(next) != EventType.INSERT || !tx.sameRsId(next, row)
                    || !tx.sameTable(next, rollbackEvent) || !tx.sameRowId(next, rollbackEvent)) {
                return NONE;
            }
            return next;
        }

        /**
         * @param row the position of the row of a multi-row insert that the rollback row reverted
         * @param rollbackEvent the position of the rollback row
         */
        void moveTo(int row, int rollbackEvent) {
            this.row = row;
            this.rollback = rollbackEvent;
        }

        void reset() {
            rollback = NONE;
        }
    }
}
