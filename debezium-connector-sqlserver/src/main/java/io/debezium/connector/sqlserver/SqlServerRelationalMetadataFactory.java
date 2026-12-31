/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.kafka.connect.errors.RetriableException;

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
    private volatile Collations collations = new Collations(Set.of(), Map.of());

    private record Collations(Set<String> caseSensitiveDatabases, Map<String, SQLException> unreadableDatabases) {
    }

    /**
     * Registers the collations of the captured databases. The connector task calls this once at start, before any table
     * is built.
     *
     * @param caseSensitiveDatabases the names of the databases whose tables are built in the case-sensitive mode; never null
     * @param unreadableDatabases the databases whose collation could not be read, with the error; never null. Asking for an
     *            editor of a table in one of them throws a {@link RetriableException}, so that the task restarts and reads
     *            the collation again rather than building the table in a mode that may be wrong.
     */
    public void setDatabaseCollationsAtStart(Collection<String> caseSensitiveDatabases, Map<String, SQLException> unreadableDatabases) {
        final Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        names.addAll(caseSensitiveDatabases);
        final Map<String, SQLException> unreadable = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        unreadable.putAll(unreadableDatabases);
        this.collations = new Collations(Collections.unmodifiableSet(names), Collections.unmodifiableMap(unreadable));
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

    // Throws for a table of a database whose collation could not be read, rather than guessing its mode
    private boolean isInCaseSensitiveDatabase(TableId tableId) {
        final String databaseName = tableId.catalog();
        if (databaseName == null) {
            return false;
        }
        final Collations current = collations;
        final SQLException readError = current.unreadableDatabases().get(databaseName);
        if (readError != null) {
            throw new RetriableException("The collation of database '" + databaseName
                    + "' could not be read when the connector started, so its tables cannot be built yet", readError);
        }
        return current.caseSensitiveDatabases().contains(databaseName);
    }
}
