/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import io.debezium.common.annotation.Incubating;
import io.debezium.relational.history.ConnectTableChangeSerializer;
import io.debezium.relational.history.JsonTableChangeSerializer;
import io.debezium.schema.SchemaNameAdjuster;

/**
 * Creates the objects that describe a connector's relational schema.
 * <p>
 * The default implementation, {@link DefaultRelationalMetadataFactory}, produces the standard
 * {@link ColumnEditorImpl} and {@link TableEditorImpl}. A connector that needs to carry additional
 * metadata on its columns or tables supplies its own factory through
 * {@link RelationalDatabaseConnectorConfig#getRelationalMetadataFactory()} and returns editors that
 * create its own {@link ColumnImpl} and {@link TableImpl} subclasses. Every path in the shared code that
 * produces a column or table that ends up in a connector's {@link Tables} obtains its editor from this factory;
 * the static {@link Column#editor()} and {@link Table#editor()} remain for callers that have no
 * connector context.
 * <p>
 * Connectors that keep the default factory still build columns and tables through the static editors in their
 * own code, such as their DDL parser listeners and their {@link io.debezium.jdbc.JdbcConnection} subclass. That is
 * correct for them, but a connector that adopts its own factory must convert every such site in its module to
 * this factory, or those columns and tables are created without its metadata.
 *
 * @author Chris Cranford
 */
@Incubating
public interface RelationalMetadataFactory {

    /**
     * @return a fresh column editor; never {@code null}. When the table of the column is known, use
     *         {@link #columnEditor(TableId)} instead.
     */
    ColumnEditor columnEditor();

    /**
     * @return a fresh table editor; never {@code null}. When the table is known, use {@link #tableEditor(TableId)}
     *         instead.
     */
    TableEditor tableEditor();

    /**
     * Creates the editor for a known table. Prefer this over {@code tableEditor().tableId(tableId)}: a factory can
     * choose the editor by table, for example by its database, as the SQL Server connector does for databases with a
     * case-sensitive collation, and the mode of an editor can't change after it is created.
     *
     * @param tableId the table; never {@code null}
     * @return a fresh table editor for the given table, with its table id set; never {@code null}
     */
    default TableEditor tableEditor(TableId tableId) {
        return tableEditor().tableId(tableId);
    }

    /**
     * Creates the editor for a column of a known table. Prefer this over {@link #columnEditor()}: when the table's column
     * names are case-sensitive (see {@link Table#isColumnNameCaseSensitive()}), the column must be marked when it is
     * created, because {@link ColumnEditor#create()} can intern it, and an unmarked column {@code id} could then be
     * replaced by an equal column {@code Id} before any table sees it. A factory that chooses the mode by table
     * overrides this method together with {@link #tableEditor(TableId)}, so that both return editors of the same mode.
     *
     * @param tableId the table the column belongs to; never {@code null}
     * @return a fresh column editor for a column of the given table; never {@code null}
     */
    default ColumnEditor columnEditor(TableId tableId) {
        return columnEditor();
    }

    /**
     * The serializer that schema history storage uses to write table definitions as JSON and to rebuild
     * them on recovery. The default writes the base fields only and rebuilds tables through this factory's
     * editors; a connector whose columns or tables carry extra metadata returns a subclass that overrides
     * the serializer's extension hooks, or that metadata is not persisted.
     *
     * @return a serializer bound to this factory; never {@code null}
     */
    default JsonTableChangeSerializer jsonTableChangesSerializer() {
        return new JsonTableChangeSerializer(this);
    }

    /**
     * The serializer that writes table definitions as Kafka Connect structs for the schema change topic.
     * A connector that adds fields to the struct returns a subclass built with a {@code SchemaFactory}
     * whose column and table schemas declare them.
     *
     * @param adjuster the schema name adjuster; may not be null
     * @return a serializer; never {@code null}
     */
    default ConnectTableChangeSerializer connectTableChangesSerializer(SchemaNameAdjuster adjuster) {
        return new ConnectTableChangeSerializer(adjuster);
    }
}
