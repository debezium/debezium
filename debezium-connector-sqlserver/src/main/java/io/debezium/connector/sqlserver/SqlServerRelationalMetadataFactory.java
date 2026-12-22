/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;

import io.debezium.relational.CaseSensitiveRelationalMetadataFactory;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.DefaultRelationalMetadataFactory;
import io.debezium.relational.RelationalMetadataFactory;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;

/**
 * Builds the tables of databases with a case-sensitive collation in the case-sensitive mode, and all other tables in the
 * default mode. SQL Server matches column names by the collation of the database: in a case-sensitive database
 * {@code Id} and {@code id} are two columns, and a query for {@code id} does not find a column named {@code ID},
 * while a case-insensitive database cannot hold such columns and matches names ignoring case. The connector can capture
 * several databases with different collations, so the mode is chosen per database.
 */
public class SqlServerRelationalMetadataFactory implements RelationalMetadataFactory {

    // Database names are compared ignoring case, so that a name spelled differently from the server still matches. On a
    // server with a case-sensitive collation, two captured databases whose names differ only by case would share the mode
    // of the case-sensitive one; that combination is not supported.
    private volatile Set<String> caseSensitiveDatabases = Set.of();

    /**
     * Registers the databases whose tables are built in the case-sensitive mode. The connector task calls this once at
     * start, before any table is built.
     *
     * @param databaseNames the names of the case-sensitive databases; never null
     */
    public void setCaseSensitiveDatabasesAtStart(Collection<String> databaseNames) {
        final Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        names.addAll(databaseNames);
        this.caseSensitiveDatabases = Collections.unmodifiableSet(names);
    }

    @Override
    public ColumnEditor columnEditor() {
        return DefaultRelationalMetadataFactory.INSTANCE.columnEditor();
    }

    @Override
    public TableEditor tableEditor() {
        // No table is known, so there is no database to ask
        return DefaultRelationalMetadataFactory.INSTANCE.tableEditor();
    }

    @Override
    public ColumnEditor columnEditor(TableId tableId) {
        return isInCaseSensitiveDatabase(tableId)
                ? CaseSensitiveRelationalMetadataFactory.INSTANCE.columnEditor()
                : DefaultRelationalMetadataFactory.INSTANCE.columnEditor();
    }

    @Override
    public TableEditor tableEditor(TableId tableId) {
        return isInCaseSensitiveDatabase(tableId)
                ? CaseSensitiveRelationalMetadataFactory.INSTANCE.tableEditor(tableId)
                : DefaultRelationalMetadataFactory.INSTANCE.tableEditor(tableId);
    }

    private boolean isInCaseSensitiveDatabase(TableId tableId) {
        return tableId.catalog() != null && caseSensitiveDatabases.contains(tableId.catalog());
    }
}
