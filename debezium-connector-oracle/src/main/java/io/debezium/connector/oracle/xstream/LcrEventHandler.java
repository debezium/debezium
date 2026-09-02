/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.xstream;

import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnection.NonRelationalTableException;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.OracleSchemaChangeEventEmitter;
import io.debezium.connector.oracle.OracleValueConverters;
import io.debezium.connector.oracle.xstream.XstreamStreamingChangeEventSource.PositionAndScn;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.Loggings;

import oracle.streams.ChunkColumnValue;
import oracle.streams.ColumnValue;
import oracle.streams.DDLLCR;
import oracle.streams.DefaultRowLCR;
import oracle.streams.LCR;
import oracle.streams.RowLCR;
import oracle.streams.StreamsException;
import oracle.streams.XStreamLCRCallbackHandler;
import oracle.streams.XStreamOut;

/**
 * Handler for Oracle DDL and DML events. Just forwards events to the {@link EventDispatcher}.
 *
 * @author Gunnar Morling
 */
class LcrEventHandler implements XStreamLCRCallbackHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(LcrEventHandler.class);

    private static final int ERR_INVALID_PROCESSED_LOW_WATERMARK = 26876;

    // Command types of the trailing pieces of a chunked XMLType row. XStream has no public constants for them.
    private static final String XML_WRITE = "XML WRITE";
    private static final String XML_DOC_START = "XML DOC_START";
    private static final String XML_DOC_END = "XML DOC_END";

    private final OracleConnectorConfig connectorConfig;
    private final ErrorHandler errorHandler;
    private final EventDispatcher<OraclePartition, TableId> dispatcher;
    private final Clock clock;
    private final OracleDatabaseSchema schema;
    private final OraclePartition partition;
    private final OracleOffsetContext offsetContext;
    private final boolean tablenameCaseInsensitive;
    private final XstreamStreamingChangeEventSource eventSource;
    private final XStreamStreamingChangeEventSourceMetrics streamingMetrics;
    private final Map<String, ChunkColumnValues> columnChunks;
    private RowLCR currentRow;
    private boolean skipChunksOfIgnoredRow;
    private boolean watermarkRecorded;

    LcrEventHandler(OracleConnectorConfig connectorConfig, ErrorHandler errorHandler,
                    EventDispatcher<OraclePartition, TableId> dispatcher, Clock clock,
                    OracleDatabaseSchema schema, OraclePartition partition, OracleOffsetContext offsetContext,
                    boolean tablenameCaseInsensitive, XstreamStreamingChangeEventSource eventSource,
                    XStreamStreamingChangeEventSourceMetrics streamingMetrics) {
        this.connectorConfig = connectorConfig;
        this.errorHandler = errorHandler;
        this.dispatcher = dispatcher;
        this.clock = clock;
        this.schema = schema;
        this.partition = partition;
        this.offsetContext = offsetContext;
        this.tablenameCaseInsensitive = tablenameCaseInsensitive;
        this.eventSource = eventSource;
        this.streamingMetrics = streamingMetrics;
        this.columnChunks = new LinkedHashMap<>();
    }

    @Override
    public void processLCR(LCR lcr) throws StreamsException {
        LOGGER.trace("Received LCR {}", lcr);
        try {
            // First set watermark to flush messages seen
            setWatermark();
            columnChunks.clear();
            skipChunksOfIgnoredRow = false;

            final LcrPosition lcrPosition = new LcrPosition(lcr.getPosition());

            // After a restart the outbound server is attached at the start of the stored position's
            // {commit SCN, SCN} tuple (see XstreamStreamingChangeEventSource#getStartPosition), so every
            // LCR of that tuple up to and including the last processed one is delivered again and is ignored.
            LcrPosition offsetLcrPosition = LcrPosition.valueOf(offsetContext.getLcrPosition());
            if (lcrPosition.compareTo(offsetLcrPosition) <= 0) {
                if (LOGGER.isDebugEnabled()) {
                    final LcrPosition recPosition = offsetLcrPosition;
                    LOGGER.debug("Ignoring change event with already processed SCN/LCR Position {}/{}, last recorded {}/{}",
                            lcrPosition,
                            lcrPosition.getScn(),
                            recPosition != null ? recPosition : "none",
                            recPosition != null ? recPosition.getScn() : "none");
                }
                if (lcr instanceof RowLCR && ((RowLCR) lcr).hasChunkData()) {
                    // The row's chunks follow through processChunk and belong to the ignored row
                    skipChunksOfIgnoredRow = true;
                }
                return;
            }

            offsetContext.markSourceEventStarted();
            offsetContext.setRowId(""); // specifically reset on each event
            offsetContext.setScn(lcrPosition.getScn());
            offsetContext.setEventCommitScn(lcrPosition.getCommitScn());
            offsetContext.setEventScn(lcrPosition.getScn());
            offsetContext.setLcrPosition(lcrPosition.toString());
            offsetContext.setTransactionId(lcr.getTransactionId());
            offsetContext.tableEvent(new TableId(lcr.getSourceDatabaseName(), lcr.getObjectOwner(), lcr.getObjectName()),
                    lcr.getSourceTime().timestampValue().toInstant());

            if (lcr instanceof RowLCR) {
                processRowLCR((RowLCR) lcr);
            }
            else if (lcr instanceof DDLLCR) {
                dispatchSchemaChangeEvent((DDLLCR) lcr);
            }
        }
        // nothing to be done here if interrupted; the event loop will be stopped in the streaming source
        catch (InterruptedException e) {
            Thread.interrupted();
            LOGGER.info("Received signal to stop, event loop will halt");
        }
        // XStream's receiveLCRCallback() doesn't reliably propagate exceptions, so we do that ourselves here
        catch (Exception e) {
            errorHandler.setProducerThrowable(e);
        }
    }

    private void processRowLCR(RowLCR row) throws InterruptedException {
        if (row.hasChunkData()) {
            // If the row has chunk data, the RowLCR cannot be immediately dispatched.
            // The handler needs to cache the current row and wait for the chunks to be delivered before
            // the event can be safely dispatched. See processChunk below.
            currentRow = row;
        }
        else if (isEmptyXmlPiece(row)) {
            // XMLType chunks (XML DOC_START / XML WRITE / XML DOC_END) normally fold into a row LCR's chunk
            // stream. One arrives standalone only when an attach lands inside the row's transaction (the
            // legacy-offset fallback): a trailing piece of an already-emitted row, nothing to emit. Gated on
            // empty old and new values, not the command type, so a hypothetical standalone XML WRITE that
            // carried real values would fall through to dispatch rather than be dropped.
            LOGGER.debug("Ignoring empty standalone XML piece {} at position {}", row.getCommandType(), new LcrPosition(row.getPosition()));
        }
        else {
            // Since the row has no chunk data, it can be dispatched immediately.
            dispatchDataChangeEvent(row, null);
        }
    }

    private static boolean isEmptyXmlPiece(RowLCR row) {
        final String command = row.getCommandType();
        final boolean xmlPiece = XML_WRITE.equals(command) || XML_DOC_START.equals(command) || XML_DOC_END.equals(command);
        return xmlPiece && isEmpty(row.getOldValues()) && isEmpty(row.getNewValues());
    }

    private static boolean isEmpty(ColumnValue[] values) {
        return values == null || values.length == 0;
    }

    private void dispatchDataChangeEvent(RowLCR lcr, Map<String, Object> chunkValues) throws InterruptedException {
        LOGGER.debug("Processing DML event {}", lcr);

        if (RowLCR.COMMIT.equals(lcr.getCommandType())) {
            final Instant commitTimestamp = lcr.getSourceTime().timestampValue().toInstant();
            dispatcher.dispatchTransactionCommittedEvent(partition, offsetContext, commitTimestamp);
            return;
        }

        TableId tableId = getTableId(lcr);

        Table table = schema.tableFor(tableId);
        if (table == null) {
            if (!connectorConfig.getTableFilters().dataCollectionFilter().isIncluded(tableId)) {
                LOGGER.trace("Table {} is new but excluded, schema change skipped.", tableId);
                return;
            }

            LOGGER.warn("Obtaining schema for table {}, which should be already loaded, this may signal potential bug in fetching table schemas.", tableId);
            final String tableDdl;
            try {
                tableDdl = getTableMetadataDdl(tableId);
            }
            catch (NonRelationalTableException e) {
                LOGGER.warn("{} The event will be skipped.", e.getMessage());
                streamingMetrics.incrementWarningCount();
                return;
            }

            LOGGER.info("Table {} will be captured.", tableId);
            dispatcher.dispatchSchemaChangeEvent(
                    partition,
                    offsetContext,
                    tableId,
                    new OracleSchemaChangeEventEmitter(
                            connectorConfig,
                            partition,
                            offsetContext,
                            tableId,
                            tableId.catalog(),
                            tableId.schema(),
                            tableDdl,
                            schema,
                            Instant.now(),
                            streamingMetrics,
                            null));

            table = schema.tableFor(tableId);
            if (table == null) {
                return;
            }
        }

        Map<String, Object> oldChunkValues = new HashMap<>(0);

        if (chunkValues == null) {
            chunkValues = new HashMap<>(0);
        }

        // LCR events may arrive both with and without chunk data.
        //
        // For example a DELETE by a primary key on a table with LOB columns will not supply any
        // LOB chunk data. In other scenarios such as an UPDATE where a LOB column is modified,
        // the updated LOB value will be provided but the prior value will not be.
        //
        // So in either case, the values need to be serialized here such that any LOB column that
        // is not explicitly provided in the map is initialized with the unavailable value
        // marker object so its transformed correctly by the value converters.
        // Note: For LOB_WRITE/LOB_TRIM/LOB_ERASE events, reselectLobValues() replaces
        // the unavailable markers with actual LOB values read from the database.

        for (Column column : schema.getLobColumnsForTable(table.id())) {
            // Xstream doesn't supply before state for LOB values; explicitly use unavailable value
            oldChunkValues.put(column.name(), OracleValueConverters.UNAVAILABLE_VALUE);
            if (!chunkValues.containsKey(column.name())) {
                // Column not supplied, initialize with unavailable value marker
                LOGGER.trace("\tColumn '{}' not supplied, initialized with unavailable value", column.name());
                chunkValues.put(column.name(), OracleValueConverters.UNAVAILABLE_VALUE);
            }
        }

        // The LCR may carry columns the in-memory relational model does not know about, for example
        // when the table's schema history is stale or incomplete. Such an event cannot be emitted
        // faithfully, so it is never emitted partially; the failure handling mode decides instead.
        final Set<String> unknownColumns = getColumnsNotInSchema(lcr, table, chunkValues);
        if (!unknownColumns.isEmpty()) {
            notifyUnknownColumnsFailure(lcr, table, unknownColumns);
            return;
        }

        // For LOB_WRITE/LOB_TRIM/LOB_ERASE, the chunk stream (if any) only carries the partial
        // delta written by DBMS_LOB, not the full post-operation value. Reselect against the
        // current row so downstream consumers see a consistent full LOB state. Gated on these
        // specific command types so regular DML is not slowed down — callers who want
        // per-DML reselection continue to use ReselectColumnsPostProcessor.
        if (RowLCR.LOB_WRITE.equals(lcr.getCommandType())
                || RowLCR.LOB_TRIM.equals(lcr.getCommandType())
                || RowLCR.LOB_ERASE.equals(lcr.getCommandType())) {
            reselectLobValues(lcr, table, chunkValues);
        }

        final Object rowIdObject = lcr.getAttribute("ROW_ID");
        if (rowIdObject != null) {
            offsetContext.setRowId(rowIdObject.toString());
        }

        dispatcher.dispatchDataChangeEvent(
                partition,
                tableId,
                new XStreamChangeRecordEmitter(
                        connectorConfig,
                        partition,
                        offsetContext,
                        lcr,
                        oldChunkValues,
                        chunkValues,
                        schema.tableFor(tableId),
                        schema,
                        clock));
    }

    /**
     * Collects the names of the columns supplied by the LCR, either as old or new values or as chunk
     * data, that the relational model of the table does not have.
     *
     * @param lcr the row LCR, should not be {@code null}
     * @param table the relational table the LCR is for, should not be {@code null}
     * @param chunkValues the resolved chunk values keyed by column name, should not be {@code null}
     * @return the names of the unknown columns in the order they were found, never {@code null}
     */
    static Set<String> getColumnsNotInSchema(RowLCR lcr, Table table, Map<String, Object> chunkValues) {
        final Set<String> unknownColumns = new LinkedHashSet<>();
        collectColumnsNotInSchema(lcr.getOldValues(), table, unknownColumns);
        collectColumnsNotInSchema(lcr.getNewValues(), table, unknownColumns);
        for (String columnName : chunkValues.keySet()) {
            if (isColumnNotInSchema(columnName, table)) {
                unknownColumns.add(columnName);
            }
        }
        return unknownColumns;
    }

    private static void collectColumnsNotInSchema(ColumnValue[] values, Table table, Set<String> unknownColumns) {
        if (values != null) {
            for (ColumnValue value : values) {
                if (isColumnNotInSchema(value.getColumnName(), table)) {
                    unknownColumns.add(value.getColumnName());
                }
            }
        }
    }

    private static boolean isColumnNotInSchema(String columnName, Table table) {
        return !XStreamChangeRecordEmitter.isIgnoredColumn(columnName) && table.columnWithName(columnName) == null;
    }

    /**
     * Handles a row LCR that supplies columns the relational model of the table does not have,
     * based on the configured event processing failure handling mode. The event is never emitted.
     *
     * @param lcr the row LCR, should not be {@code null}
     * @param table the relational table the LCR is for, should not be {@code null}
     * @param unknownColumns the names of the columns not in the relational model, should not be empty
     */
    private void notifyUnknownColumnsFailure(RowLCR lcr, Table table, Set<String> unknownColumns) {
        final String message = String.format(
                "The %s event for table %s with SCN %s (LCR position %s, transaction %s) has columns %s that are not "
                        + "in the connector's schema for the table, which has columns %s. The connector's schema is stale "
                        + "or incomplete, for example after a table was re-created with CREATE TABLE ... AS SELECT. "
                        + "Refresh the table's schema, for example by recovering the schema history, so the table's "
                        + "events can be emitted.",
                lcr.getCommandType(),
                table.id(),
                offsetContext.getScn(),
                offsetContext.getLcrPosition(),
                lcr.getTransactionId(),
                unknownColumns,
                table.retrieveColumnNames());

        switch (connectorConfig.getEventProcessingFailureHandlingMode()) {
            case FAIL -> {
                Loggings.logErrorAndTraceRecord(LOGGER, lcr, message);
                throw new DebeziumException(message);
            }
            case WARN -> {
                Loggings.logWarningAndTraceRecord(LOGGER, lcr, message + " This event will be skipped and will not be emitted.");
                streamingMetrics.incrementWarningCount();
            }
            default -> Loggings.logDebugAndTraceRecord(LOGGER, lcr, message + " This event will be skipped and will not be emitted.");
        }
    }

    private void dispatchSchemaChangeEvent(DDLLCR ddlLcr) throws InterruptedException {
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Processing DDL event {}", ddlLcr.getDDLText());
        }

        TableId tableId = getTableId(ddlLcr);

        dispatcher.dispatchSchemaChangeEvent(
                partition,
                offsetContext,
                tableId,
                new OracleSchemaChangeEventEmitter(
                        connectorConfig,
                        partition,
                        offsetContext,
                        tableId,
                        ddlLcr.getSourceDatabaseName(),
                        ddlLcr.getObjectOwner(),
                        ddlLcr.getDDLText(),
                        schema,
                        ddlLcr.getSourceTime().timestampValue().toInstant(),
                        streamingMetrics,
                        () -> processTruncateEvent(ddlLcr)));
    }

    private void processTruncateEvent(DDLLCR ddlLcr) {
        LOGGER.debug("Handling truncate event");
        DefaultRowLCR rowLCR = new DefaultRowLCR(
                ddlLcr.getSourceDatabaseName(),
                ddlLcr.getCommandType(),
                ddlLcr.getObjectOwner(),
                ddlLcr.getObjectName(),
                ddlLcr.getTransactionId(),
                ddlLcr.getTag(),
                ddlLcr.getPosition(),
                ddlLcr.getSourceTime());
        try {
            dispatchDataChangeEvent(rowLCR, null);
        }
        catch (InterruptedException e) {
            throw new RuntimeException("Interrupted", e);
        }

    }

    private TableId getTableId(LCR lcr) {
        if (!this.tablenameCaseInsensitive) {
            return new TableId(lcr.getSourceDatabaseName(), lcr.getObjectOwner(), lcr.getObjectName());
        }
        else {
            return new TableId(lcr.getSourceDatabaseName(), lcr.getObjectOwner(), lcr.getObjectName().toLowerCase());
        }
    }

    private String getTableMetadataDdl(TableId tableId) throws NonRelationalTableException {
        LOGGER.info("Getting database metadata for table '{}'", tableId);
        try {
            return getConnection().getTableMetadataDdl(tableId);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to get table DDL metadata for: " + tableId, e);
        }
    }

    /**
     * Returns the shared out-of-bands JDBC connection (DDL fetch, LOB reselect). The
     * connection's lifecycle and PDB session pinning are owned by the streaming source.
     */
    private OracleConnection getConnection() throws SQLException {
        return eventSource.getOutOfBandsConnection();
    }

    private void setWatermark() {
        if (eventSource.getXsOut() == null) {
            return;
        }
        final PositionAndScn message = eventSource.receivePublishedPosition();
        if (message == null) {
            return;
        }
        try {
            LOGGER.debug("Recording offsets to Oracle");
            if (message.position != null) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Recording position {}", message.position);
                }
                eventSource.getXsOut().setProcessedLowWatermark(
                        message.position.getRawPosition(),
                        message.position.getRawPosition(),
                        XStreamOut.DEFAULT_MODE);
            }
            else if (message.scn != null) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Recording position with SCN {}", message.scn);
                }
                eventSource.getXsOut().setProcessedLowWatermark(
                        message.scn,
                        message.scn,
                        XStreamOut.DEFAULT_MODE);
            }
            else {
                LOGGER.warn("Nothing in offsets could be recorded to Oracle");
                return;
            }
            watermarkRecorded = true;
            LOGGER.trace("Offsets recorded to Oracle");
        }
        catch (StreamsException e) {
            if (e.getErrorCode() == ERR_INVALID_PROCESSED_LOW_WATERMARK) {
                // ORA-26876: the position is below the server's processed low position, which it never moves
                // back. Not upgrade-specific (an offset reset/rewind does it too) and harmless, since resume
                // uses the stored Kafka offset, not this watermark. Before the first accepted watermark it is
                // the expected upgrade catch-up (INFO, self-heals); after one, the offset moved backwards (WARN).
                final LcrPosition behind = message.position != null ? message.position : new LcrPosition(message.scn);
                if (watermarkRecorded) {
                    LOGGER.warn("Outbound server {} rejected processed low position {} as behind the one already recorded; "
                            + "the committed offset appears to have moved backwards (for example an offset reset). "
                            + "Streaming continues from the server's position", connectorConfig.getXStreamOutboundServerName(), behind);
                }
                else {
                    LOGGER.info("Outbound server {} processed low position is ahead of {} and was not moved back; "
                            + "this is expected on the first start after an upgrade and clears once offsets advance past it",
                            connectorConfig.getXStreamOutboundServerName(), behind);
                }
                return;
            }
            throw new DebeziumException("Couldn't set processed low watermark", e);
        }
    }

    @Override
    public void processChunk(ChunkColumnValue chunk) throws StreamsException {
        if (skipChunksOfIgnoredRow) {
            // The row these chunks belong to was ignored as already processed, see processLCR
            if (chunk.isEndOfRow()) {
                skipChunksOfIgnoredRow = false;
            }
            return;
        }
        try {
            columnChunks.computeIfAbsent(chunk.getColumnName(), v -> new ChunkColumnValues()).add(chunk);
            if (chunk.isEndOfRow()) {
                resolveAndDispatchCurrentChunkedRow();
            }
        }
        catch (Exception e) {
            // An exception thrown out of this callback surfaces as an opaque ORA-26824 from the native
            // XStream client rather than the actual cause, so propagate it ourselves like processLCR does
            errorHandler.setProducerThrowable(e);
        }
    }

    @Override
    public LCR createLCR() throws StreamsException {
        throw new UnsupportedOperationException("Should never be called");
    }

    @Override
    public ChunkColumnValue createChunk() throws StreamsException {
        throw new UnsupportedOperationException("Should never be called");
    }

    private void resolveAndDispatchCurrentChunkedRow() {
        try {
            // Map of resolved chunk values
            Map<String, Object> resolvedChunkValues = new HashMap<>();

            // All chunks have been dispatched to the event handler, combine the chunks now.
            for (Map.Entry<String, ChunkColumnValues> entry : columnChunks.entrySet()) {
                final String columnName = entry.getKey();
                final ChunkColumnValues chunkValues = entry.getValue();

                if (chunkValues.isEmpty()) {
                    LOGGER.trace("Column '{}' has no chunk values.", columnName);
                    continue;
                }

                final int type = chunkValues.getChunkType();
                switch (type) {
                    case ChunkColumnValue.CLOB:
                    case ChunkColumnValue.NCLOB:
                        resolvedChunkValues.put(columnName, chunkValues.getStringValue());
                        break;

                    case ChunkColumnValue.XMLTYPE:
                        resolvedChunkValues.put(columnName, chunkValues.getXmlValue());
                        break;

                    case ChunkColumnValue.RAW:
                    case ChunkColumnValue.BLOB:
                        resolvedChunkValues.put(columnName, chunkValues.getByteArray());
                        break;

                    default:
                        LOGGER.trace("Received an unsupported chunk type '{}' for column '{}', ignored.", type, columnName);
                        break;
                }
            }

            columnChunks.clear();

            dispatchDataChangeEvent(currentRow, resolvedChunkValues);
        }
        catch (InterruptedException e) {
            Thread.interrupted();
            LOGGER.info("Received signal to stop, event loop will halt");
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed to process chunk data", e);
        }
    }

    /**
     * Re-reads full LOB column values from the source database for
     * {@code LOB_WRITE} / {@code LOB_TRIM} / {@code LOB_ERASE} events and
     * overwrites the corresponding entries in {@code chunkValues}.
     *
     * <p>The chunk data XStream delivers for these operations is only the
     * partial delta passed to {@code DBMS_LOB.WRITE} / {@code WRITEAPPEND}
     * / {@code TRIM} / {@code ERASE}, not the full post-operation LOB
     * value. Reselecting against the current row is the only way to
     * materialize a consistent full value for downstream consumers.
     *
     * <p>Delegates to {@link OracleConnection#reselectColumns} so this path
     * shares the existing SQL builder, identifier quoting, and flashback
     * fallback logic with the {@code ReselectColumnsPostProcessor} path.
     *
     * <p>When the re-selection cannot be performed (no primary key, incomplete
     * primary key in the LCR, or the row no longer exists), every LOB column is
     * reported with {@link OracleValueConverters#UNAVAILABLE_VALUE} instead. The
     * partial chunk delta must never be emitted as if it were the full column
     * value.
     */
    private void reselectLobValues(RowLCR row, Table table, Map<String, Object> chunkValues) {
        if (chunkValues.isEmpty()) {
            return;
        }

        final List<String> pkColumns = table.primaryKeyColumnNames();
        if (pkColumns.isEmpty()) {
            LOGGER.warn("Cannot reselect LOB values for table {}: no primary key defined, "
                    + "LOB columns will be emitted with the unavailable value placeholder "
                    + "(tx={}, scn={}, rowId={}).",
                    table.id(), row.getTransactionId(), offsetContext.getScn(),
                    row.getAttribute("ROW_ID"));
            markLobValuesUnavailable(chunkValues);
            return;
        }

        // PK values: prefer newValues, fall back to oldValues for any that are missing.
        final Map<String, Object> pkValuesMap = new LinkedHashMap<>();
        if (row.getNewValues() != null) {
            for (ColumnValue cv : row.getNewValues()) {
                if (pkColumns.contains(cv.getColumnName())) {
                    pkValuesMap.put(cv.getColumnName(), cv.getColumnData());
                }
            }
        }
        if (pkValuesMap.size() < pkColumns.size() && row.getOldValues() != null) {
            for (ColumnValue cv : row.getOldValues()) {
                if (pkColumns.contains(cv.getColumnName())
                        && !pkValuesMap.containsKey(cv.getColumnName())) {
                    pkValuesMap.put(cv.getColumnName(), cv.getColumnData());
                }
            }
        }
        if (pkValuesMap.size() < pkColumns.size()) {
            LOGGER.warn("Cannot reselect LOB values for table {}: incomplete primary key in LCR, "
                    + "LOB columns will be emitted with the unavailable value placeholder "
                    + "(tx={}, scn={}, rowId={}).",
                    table.id(), row.getTransactionId(), offsetContext.getScn(),
                    row.getAttribute("ROW_ID"));
            markLobValuesUnavailable(chunkValues);
            return;
        }

        final List<Object> pkValues = new ArrayList<>(pkColumns.size());
        for (String pkColumn : pkColumns) {
            pkValues.add(pkValuesMap.get(pkColumn));
        }

        final List<String> lobColumnNames = new ArrayList<>(chunkValues.keySet());

        try {
            // reselectColumns advances the ResultSet cursor internally before invoking
            // the consumer, so we read column values directly without calling rs.next().
            // A return of `false` means no matching row was found — typically the row
            // was deleted between the LCR emission and our reselect.
            //
            // Passing the event's source info enables the flashback "AS OF SCN" query
            // (keyed on commit_scn, set by processLCR before we get here) so the
            // reselect observes the row as of this event rather than its latest state,
            // matching the LogMiner reselect semantics. OracleConnection falls back to
            // a plain query on ORA-01555/ORA-01466.
            final OracleConnection connection = getConnection();
            final boolean found = connection.reselectColumns(table, lobColumnNames, pkColumns, pkValues,
                    offsetContext.getSourceInfo(), rs -> {
                        for (int i = 0; i < lobColumnNames.size(); i++) {
                            final String colName = lobColumnNames.get(i);
                            final Column column = table.columnWithName(colName);
                            if (column == null) {
                                // The lobColumnNames list comes from chunkValues, which was populated
                                // earlier in dispatchDataChangeEvent from schema.getLobColumnsForTable(table.id())
                                // — i.e. columns of the same Table we're using here. A null lookup
                                // means our schema view is internally inconsistent; fail loudly so the
                                // root cause surfaces instead of emitting partial-but-passing data.
                                throw new DebeziumException("Schema cache for table " + table.id()
                                        + " does not include LOB column '" + colName
                                        + "' that was registered for reselection (tx=" + row.getTransactionId()
                                        + ", scn=" + offsetContext.getScn() + ").");
                            }
                            // Always overwrite — including with null — so a column whose row truly
                            // holds NULL is reported as null, not as the UNAVAILABLE_VALUE placeholder
                            // that was pre-seeded in chunkValues. (Without this, a multi-LOB row whose
                            // LOB op only touched one column would emit the unavailable marker for the
                            // others.)
                            if (column.jdbcType() == Types.BLOB) {
                                // Materialize immediately: a Blob locator's validity is tied to the
                                // session state, while these values are converted at dispatch time.
                                chunkValues.put(colName, rs.getBytes(i + 1));
                            }
                            else {
                                // Delegate to the Oracle-specific column rules (JSON, XMLTYPE,
                                // temporal types) so this path stays consistent with the snapshot
                                // reads and ReselectColumnsPostProcessor.
                                chunkValues.put(colName, connection.getColumnValue(rs, i + 1, column, table));
                            }
                        }
                    });
            if (!found) {
                LOGGER.warn("Reselect for table {} returned no rows, the row may have been deleted "
                        + "between the LCR and the reselect, LOB columns will be emitted with the "
                        + "unavailable value placeholder (tx={}, scn={}, rowId={}).",
                        table.id(), row.getTransactionId(), offsetContext.getScn(),
                        row.getAttribute("ROW_ID"));
                markLobValuesUnavailable(chunkValues);
            }
        }
        catch (SQLException e) {
            // Match BaseChangeRecordEmitter.emitUpdateAsPrimaryKeyChangeRecord — surface
            // the failure rather than emit partial chunk data with UNAVAILABLE_VALUE
            // placeholders. A silent fallback masks real configuration problems
            // (wrong PDB, missing privileges, table not yet visible) and produces
            // wire records that fail downstream assertions in non-obvious ways.
            throw new DebeziumException("Failed to reselect LOB values for table " + table.id()
                    + " (tx=" + row.getTransactionId() + ", scn=" + offsetContext.getScn()
                    + ", rowId=" + row.getAttribute("ROW_ID") + ")", e);
        }
    }

    /**
     * Replaces every LOB column entry with the unavailable value placeholder so that a partial
     * {@code LOB_WRITE} chunk is never emitted as the column's full value.
     */
    private static void markLobValuesUnavailable(Map<String, Object> chunkValues) {
        chunkValues.replaceAll((column, value) -> OracleValueConverters.UNAVAILABLE_VALUE);
    }

}
