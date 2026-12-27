/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.oracle.antlr.OracleDdlParser;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingAdapter;
import io.debezium.pipeline.spi.SchemaChangeEventEmitter;
import io.debezium.relational.Attribute;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.relational.ddl.DdlChanges;
import io.debezium.relational.ddl.DdlParserListener;
import io.debezium.relational.ddl.DdlParserListener.TableAlteredEvent;
import io.debezium.relational.ddl.DdlParserListener.TableCreatedEvent;
import io.debezium.relational.ddl.DdlParserListener.TableDroppedEvent;
import io.debezium.relational.ddl.DdlParserListener.TableTruncatedEvent;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.text.MultipleParsingExceptions;
import io.debezium.text.ParsingException;

import oracle.jdbc.OracleTypes;

/**
 * {@link SchemaChangeEventEmitter} implementation based on Oracle.
 *
 * @author Gunnar Morling
 */
public class OracleSchemaChangeEventEmitter implements SchemaChangeEventEmitter {

    private static final Logger LOGGER = LoggerFactory.getLogger(OracleSchemaChangeEventEmitter.class);

    private static final Pattern ALTER_TABLE_STATEMENT = Pattern.compile(
            "\\s*+(?:(?:/\\*.*?\\*/|--[^\\n]*+\\n)\\s*+)*+ALTER\\s++TABLE\\b", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    // Both patterns err on the side of UNKNOWN, a false match only means that a dropped table is not recovered
    private static final Pattern ALTER_OF_COLUMN_ORDER = Pattern.compile(
            "\\b(?:UNUSED|INVISIBLE|VISIBLE|DEFAULT|ARCHIVAL)\\b|\\bDROP\\s*+(?:COLUMN\\b|COLUMNS\\b|\\()|\\bAS\\s*+\\(",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern CREATE_OF_OTHER_COLUMN_ORDER = Pattern.compile(
            "\\bINVISIBLE\\b|\\bAS\\s*+\\(|\\bROW\\s++ARCHIVAL\\b", Pattern.CASE_INSENSITIVE);

    private static final Pattern SUPPLEMENTAL_LOG_STATEMENT = Pattern.compile(
            "\\s*+ALTER\\s++TABLE\\s++\\S++\\s++(?:ADD|DROP)\\s++SUPPLEMENTAL\\s++LOG\\b.*+",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    // Data types whose columns take one position of the segment each, and whose values, which LogMiner reports as
    // HEXTORAW with the bytes of the column once the table is dropped, the value converters can read
    private static final Set<Integer> DROPPED_TABLE_DATA_TYPES = Set.of(
            Types.NUMERIC, Types.DECIMAL, Types.INTEGER, Types.SMALLINT, Types.FLOAT, Types.REAL, Types.DOUBLE,
            OracleTypes.BINARY_FLOAT, OracleTypes.BINARY_DOUBLE,
            Types.CHAR, Types.NCHAR, Types.VARCHAR, Types.NVARCHAR,
            OracleTypes.RAW, Types.VARBINARY,
            Types.DATE, Types.TIMESTAMP,
            OracleTypes.INTERVALYM, OracleTypes.INTERVALDS,
            Types.BLOB, Types.CLOB, Types.NCLOB);

    private Boolean columnOrderOfCatalog;
    private final OraclePartition partition;
    private final OracleOffsetContext offsetContext;
    private final TableId tableId;
    private final OracleDatabaseSchema schema;
    private final Instant changeTime;
    private final String sourceDatabaseName;
    private final String objectOwner;
    private final String ddlText;
    private final TableFilter filters;
    private final AbstractOracleStreamingChangeEventSourceMetrics streamingMetrics;
    private final TruncateReceiver truncateReceiver;
    private final OracleConnectorConfig connectorConfig;
    private final Long objectId;
    private final Long dataObjectId;

    public OracleSchemaChangeEventEmitter(OracleConnectorConfig connectorConfig, OraclePartition partition,
                                          OracleOffsetContext offsetContext, TableId tableId, String sourceDatabaseName,
                                          String objectOwner, String ddlText, OracleDatabaseSchema schema,
                                          Instant changeTime, AbstractOracleStreamingChangeEventSourceMetrics streamingMetrics,
                                          TruncateReceiver truncateReceiver) {
        this(connectorConfig, partition, offsetContext, tableId, sourceDatabaseName, objectOwner, null, null,
                ddlText, schema, changeTime, streamingMetrics, truncateReceiver);
    }

    public OracleSchemaChangeEventEmitter(OracleConnectorConfig connectorConfig, OraclePartition partition,
                                          OracleOffsetContext offsetContext, TableId tableId, String sourceDatabaseName,
                                          String objectOwner, Long objectId, Long dataObjectId, String ddlText,
                                          OracleDatabaseSchema schema, Instant changeTime,
                                          AbstractOracleStreamingChangeEventSourceMetrics streamingMetrics,
                                          TruncateReceiver truncateReceiver) {
        this.partition = partition;
        this.offsetContext = offsetContext;
        this.tableId = tableId;
        this.sourceDatabaseName = sourceDatabaseName;
        this.objectOwner = objectOwner;
        this.ddlText = ddlText;
        this.schema = schema;
        this.changeTime = changeTime;
        this.streamingMetrics = streamingMetrics;
        this.filters = connectorConfig.getTableFilters().dataCollectionFilter();
        this.truncateReceiver = truncateReceiver;
        this.connectorConfig = connectorConfig;
        // These are only provided by LogMiner
        this.objectId = objectId;
        this.dataObjectId = dataObjectId;
    }

    @Override
    public void emitSchemaChangeEvent(Receiver receiver) throws InterruptedException {
        // Cache a copy of the table's schema prior to parsing the DDL.
        // This is needed in the event that the parsed DDL is a drop table
        // todo: verify whether this is actually necessary in the emitted SchemaChangeEvent
        final Table tableBefore = schema.tableFor(tableId);

        // Marked before parsing, the parser keeps the attribute, and a statement may fail to parse.
        // Without the recovery the order is not maintained, so any ALTER TABLE makes a recorded one stale.
        final boolean columnOrderKnown = schema.isColumnOrderKnown(tableId);
        if (tableBefore != null && (mayChangeColumnOrder(ddlText)
                || (!connectorConfig.isLogMiningDroppedTableRecovery() && isAlterTable(ddlText)))) {
            applyColumnOrder(tableId, false);
        }
        boolean parsed = true;

        final OracleDdlParser parser = schema.getDdlParser();
        DdlChanges ddlChanges = new DdlChanges();
        try {
            parser.setCurrentDatabase(sourceDatabaseName);
            parser.setCurrentSchema(objectOwner);
            ddlChanges = parser.parse(ddlText, schema.getTables());
        }
        catch (ParsingException | MultipleParsingExceptions e) {
            parsed = false;
            if (schema.skipUnparseableDdlStatements()) {
                LOGGER.warn("Ignoring unparsable DDL statement '{}':", ddlText, e);
                streamingMetrics.incrementWarningCount();
                streamingMetrics.incrementSchemaChangeParseErrorCount();
            }
            else {
                throw e;
            }
        }

        // No schema change event records the mark, which the recovery would lose
        if (columnOrderKnown && ddlChanges.isEmpty()
                && (!schema.isColumnOrderKnown(tableId) || (!parsed && isAlterTable(ddlText)))) {
            schema.recordUnknownColumnOrder(partition, offsetContext, tableId);
        }

        if (!ddlChanges.isEmpty() && (filters.isIncluded(tableId) || !schema.storeOnlyCapturedTables())) {
            List<SchemaChangeEvent> changeEvents = new ArrayList<>();
            ddlChanges.getEventsByDatabase((String dbName, List<DdlParserListener.Event> events) -> {
                events.forEach(event -> {
                    switch (event.type()) {
                        case CREATE_TABLE:
                            changeEvents.add(createTableEvent(partition, (TableCreatedEvent) event));
                            break;
                        case ALTER_TABLE:
                            changeEvents.add(alterTableEvent(partition, (TableAlteredEvent) event));
                            break;
                        case DROP_TABLE:
                            changeEvents.add(dropTableEvent(partition, tableBefore, (TableDroppedEvent) event));
                            break;
                        case TRUNCATE_TABLE:
                            changeEvents.add(truncateTableEvent(partition, (TableTruncatedEvent) event));
                            break;
                        default:
                            LOGGER.info("Skipped DDL event type {}: {}", event.type(), ddlText);
                            break;
                    }
                });
            });

            for (SchemaChangeEvent event : changeEvents) {
                if (!schema.skipSchemaChangeEvent(event)) {
                    if (SchemaChangeEvent.SchemaChangeEventType.TRUNCATE == event.getType()) {
                        truncateReceiver.processTruncateEvent();
                    }
                    else {
                        receiver.schemaChangeEvent(event);
                    }

                }
            }
        }
    }

    private SchemaChangeEvent createTableEvent(OraclePartition partition, TableCreatedEvent event) {
        applyTableObjectAttributes(tableId);
        // The DDL of DBMS_METADATA does not show unused columns, the catalog is asked for such a statement
        applyColumnOrder(tableId, columnOrderOfCatalog != null ? columnOrderOfCatalog : !CREATE_OF_OTHER_COLUMN_ORDER.matcher(ddlText).find());
        offsetContext.tableEvent(tableId, changeTime);
        return SchemaChangeEvent.ofCreate(
                partition,
                offsetContext,
                tableId.catalog(),
                tableId.schema(),
                event.statement(),
                schema.tableFor(event.tableId()),
                false);
    }

    private SchemaChangeEvent alterTableEvent(OraclePartition partition, TableAlteredEvent event) {
        final Set<TableId> tableIds = new LinkedHashSet<>();
        tableIds.add(tableId);
        tableIds.add(event.tableId());

        applyTableObjectAttributes(event.tableId());
        final Table altered = schema.tableFor(event.tableId());
        if (altered != null && hasColumnOfUnsupportedType(altered)) {
            applyColumnOrder(event.tableId(), false);
        }
        offsetContext.tableEvent(tableIds, changeTime);
        if (tableId == null) {
            return SchemaChangeEvent.ofAlter(
                    partition,
                    offsetContext,
                    tableId.catalog(),
                    tableId.schema(),
                    event.statement(),
                    schema.tableFor(event.tableId()));
        }
        else {
            return SchemaChangeEvent.ofRename(
                    partition,
                    offsetContext,
                    tableId.catalog(),
                    tableId.schema(),
                    event.statement(),
                    schema.tableFor(event.tableId()),
                    tableId);
        }
    }

    private SchemaChangeEvent dropTableEvent(OraclePartition partition, Table tableSchemaBeforeDrop, TableDroppedEvent event) {
        // intentionally no need to apply table attributes
        offsetContext.tableEvent(tableId, changeTime);
        if (tableSchemaBeforeDrop != null && connectorConfig.isLogMiningDroppedTableRecovery()
                && connectorConfig.getAdapter() instanceof AbstractLogMinerStreamingAdapter) {
            // With another object id this is not the dropped table, so the position of the drop is not moved for it
            final Attribute recorded = tableSchemaBeforeDrop.attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID);
            if (recorded != null && !Objects.equals(recorded.asLong(), objectId)) {
                final TableEditor editor = tableSchemaBeforeDrop.edit();
                editor.removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID);
                editor.removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION);
                tableSchemaBeforeDrop = editor.create();
            }
        }
        return SchemaChangeEvent.ofDrop(
                partition,
                offsetContext,
                tableId.catalog(),
                tableId.schema(),
                event.statement(),
                tableSchemaBeforeDrop);
    }

    private SchemaChangeEvent truncateTableEvent(OraclePartition partition, TableTruncatedEvent event) {
        applyTableObjectAttributes(event.tableId());
        offsetContext.tableEvent(tableId, changeTime);
        return SchemaChangeEvent.ofTruncate(
                partition,
                offsetContext,
                tableId.catalog(),
                tableId.schema(),
                event.statement(),
                schema.tableFor(event.tableId()));
    }

    /**
     * Uses the column order that the catalog reports for a {@code CREATE TABLE} statement that is not read from the redo.
     */
    public void setColumnOrderOfCatalog(boolean matches) {
        this.columnOrderOfCatalog = matches;
    }

    static boolean mayChangeColumnOrder(String ddlText) {
        return isAlterTable(ddlText) && ALTER_OF_COLUMN_ORDER.matcher(ddlText).find();
    }

    private static boolean isAlterTable(String ddlText) {
        return ALTER_TABLE_STATEMENT.matcher(ddlText).lookingAt();
    }

    /**
     * Whether the statement can change the columns of a table: any {@code ALTER TABLE} other than one of
     * supplemental logging.
     */
    public static boolean mayChangeColumns(String ddlText) {
        return isAlterTable(ddlText) && !SUPPLEMENTAL_LOG_STATEMENT.matcher(ddlText).matches();
    }

    /**
     * Whether the table has a column that the changes of the dropped table cannot be read with. Object types and
     * collections take hidden columns in the segment, {@code LONG} columns are stored apart, the bytes of a
     * {@code ROWID} or {@code UROWID} are not its text, a {@code TIMESTAMP WITH TIME ZONE} may hold the
     * number of a time zone region instead of an offset, and a {@code TIMESTAMP WITH LOCAL TIME ZONE} is stored in the
     * time zone of the database, which the value converters do not know.
     */
    public static boolean hasColumnOfUnsupportedType(Table table) {
        // A ROWID column is a VARCHAR in the model when it was read from DDL
        return table.columns().stream()
                .anyMatch(column -> column.typeName() == null || "ROWID".equalsIgnoreCase(column.typeName())
                        || !DROPPED_TABLE_DATA_TYPES.contains(column.jdbcType()));
    }

    private void applyColumnOrder(TableId tableId, boolean matches) {
        final Table table = schema.tableFor(tableId);
        // A recorded order is maintained even without the recovery, which can be enabled again
        if (table != null && connectorConfig.getAdapter() instanceof AbstractLogMinerStreamingAdapter
                && (connectorConfig.isLogMiningDroppedTableRecovery()
                        || table.attributeWithName(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER) != null)) {
            final TableEditor editor = table.edit();
            editor.addAttribute(OracleDatabaseSchema.columnOrderAttribute(matches && !hasColumnOfUnsupportedType(table)));
            schema.getTables().overwriteTable(editor.create());
        }
    }

    void applyTableObjectAttributes(TableId tableId) {
        if (connectorConfig.getAdapter() instanceof AbstractLogMinerStreamingAdapter) {
            // The object ids resolve the changes of a table that was dropped, which the hybrid strategy does by
            // default, and any strategy does with the dropped table recovery.
            if (OracleConnectorConfig.LogMiningStrategy.HYBRID.equals(connectorConfig.getLogMiningStrategy())
                    || connectorConfig.isLogMiningDroppedTableRecovery()) {
                // todo: centralize this with other attribute set locations
                final Table table = schema.tableFor(tableId);
                if (table != null) {
                    // If the table has not yet been registered, there is nothing to apply
                    final TableEditor editor = table.edit();
                    editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create());
                    editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_DATA_OBJECT_ID).value(dataObjectId).create());
                    if (connectorConfig.isLogMiningDroppedTableRecovery()) {
                        // The object id is of the current incarnation, unless the statement is in redo that a flashback
                        // of the pluggable database abandoned
                        final String incarnation = schema.getDatabaseIncarnation();
                        if (incarnation == null || !schema.isRedoOfCurrentIncarnation(offsetContext.getEventScn())) {
                            // Without a value the object id is of no known incarnation
                            editor.removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION);
                        }
                        else {
                            editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION)
                                    .value(incarnation).create());
                        }
                    }
                    schema.getTables().overwriteTable(editor.create());
                }
                else {
                    LOGGER.debug("Cannot apply table attributes to table '{}', schema is not yet registered.", tableId);
                }
            }
        }
    }

}
