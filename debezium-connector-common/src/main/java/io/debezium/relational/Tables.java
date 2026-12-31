/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.kafka.connect.data.Schema;

import io.debezium.annotation.ThreadSafe;
import io.debezium.function.Predicates;
import io.debezium.schema.DataCollectionFilters.DataCollectionFilter;
import io.debezium.schema.DatabaseSchema;
import io.debezium.util.Collect;
import io.debezium.util.FunctionalReadWriteLock;
import io.debezium.util.Interner;

/**
 * Structural definitions for a set of tables in a JDBC database.
 *
 * @author Randall Hauch
 */
@ThreadSafe
public final class Tables {

    /**
     * A filter for tables.
     */
    @FunctionalInterface
    public interface TableFilter extends DataCollectionFilter<TableId> {

        /** The excluded decisions a caching filter keeps unless configured otherwise: 0 means all of them. */
        int DEFAULT_MAX_EXCLUDED = 0;

        /**
         * Determines whether the given table should be included in the current {@link DatabaseSchema}.
         */
        @Override
        boolean isIncluded(TableId tableId);

        /**
         * Creates a {@link TableFilter} from the given predicate.
         */
        static TableFilter fromPredicate(Predicate<TableId> predicate) {
            return t -> predicate.test(t);
        }

        /**
         * Creates a {@link TableFilter} that includes all tables.
         */
        static TableFilter includeAll() {
            return t -> true;
        }

        /**
         * Creates a {@link TableFilter} that caches the results of the given filter.
         *
         * @param filter the filter to wrap; may not be null
         * @return a caching filter
         */
        static TableFilter cached(TableFilter filter) {
            return cached(filter, DEFAULT_MAX_EXCLUDED);
        }

        /**
         * Creates a {@link TableFilter} that caches the results of the given filter, keeping at most the given
         * number of excluded decisions.
         *
         * @param filter the filter to wrap; may not be null
         * @param maxExcluded how many excluded decisions to keep, the least recently used one is evicted beyond that;
         *            0 keeps them all
         * @return a caching filter
         */
        static TableFilter cached(TableFilter filter, int maxExcluded) {
            return new CachingTableFilter(filter, maxExcluded);
        }
    }

    /**
     * A {@link TableFilter} that caches the results of another filter.
     * <p>
     * The results are cached by the parts of the table ids rather than by the table ids themselves: table ids are
     * equal when their string representations are, e.g. a table {@code tab} in catalog {@code c} and one in schema
     * {@code c}, whereas a filter may well include only one of them.
     */
    private static final class CachingTableFilter implements TableFilter {

        private record CacheKey(String catalog, String schema, String table) {

            CacheKey(TableId tableId) {
                this(tableId.catalog(), tableId.schema(), tableId.table());
            }
        }

        private final TableFilter delegate;
        private final Set<CacheKey> included = ConcurrentHashMap.newKeySet();
        private final Map<CacheKey, Boolean> excluded;

        CachingTableFilter(TableFilter delegate, int maxExcluded) {
            this.delegate = Objects.requireNonNull(delegate);
            // a snapshot asks about every table on the server, so the excluded decisions can be bounded
            this.excluded = maxExcluded > 0 ? Collections.synchronizedMap(newLruMap(maxExcluded)) : new ConcurrentHashMap<>();
        }

        private static Map<CacheKey, Boolean> newLruMap(int maxSize) {
            return new LinkedHashMap<>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<CacheKey, Boolean> eldest) {
                    return size() > maxSize;
                }
            };
        }

        @Override
        public boolean isIncluded(TableId tableId) {
            final CacheKey key = new CacheKey(tableId);
            if (included.contains(key)) {
                return true;
            }
            if (excluded.get(key) != null) {
                return false;
            }
            final boolean result = delegate.isIncluded(tableId);
            if (result) {
                included.add(new CacheKey(Interner.intern(tableId)));
            }
            else {
                excluded.put(key, Boolean.TRUE);
            }
            return result;
        }
    }

    public static class ColumnNameFilterFactory {

        /**
         * Build the {@link ColumnNameFilter} that determines whether a column identified by a given {@link ColumnId} is to be included,
         * using the given comma-separated regular expression patterns defining which columns (if any) should be <i>excluded</i>.
         * <p>
         * Note that this predicate is completely independent of the table selection predicate, so it is expected that this predicate
         * be used only <i>after</i> the table selection predicate determined the table containing the column(s) is to be used.
         *
         * @param fullyQualifiedColumnNames the comma-separated list of fully-qualified column names to exclude; may be null or
         * @return a column name filter; never null
         */
        public static ColumnNameFilter createExcludeListFilter(String fullyQualifiedColumnNames, ColumnFilterMode columnFilterMode) {
            Predicate<ColumnId> delegate = Predicates.excludes(fullyQualifiedColumnNames, ColumnId::toString);
            return (catalogName, schemaName, tableName, columnName) -> delegate
                    .test(new ColumnId(columnFilterMode.getTableIdForFilter(catalogName, schemaName, tableName), columnName));
        }

        /**
         * Build the {@link ColumnNameFilter} that determines whether a column identified by a given {@link ColumnId} is to be included,
         * using the given comma-separated regular expression patterns defining which columns (if any) should be <i>included</i>.
         * <p>
         * Note that this predicate is completely independent of the table selection predicate, so it is expected that this predicate
         * be used only <i>after</i> the table selection predicate determined the table containing the column(s) is to be used.
         *
         * @param fullyQualifiedColumnNames the comma-separated list of fully-qualified column names to  include; may be null or
         * @return a column name filter; never null
         */
        public static ColumnNameFilter createIncludeListFilter(String fullyQualifiedColumnNames, ColumnFilterMode columnFilterMode) {
            Predicate<ColumnId> delegate = Predicates.includes(fullyQualifiedColumnNames, ColumnId::toString);
            return (catalogName, schemaName, tableName, columnName) -> delegate
                    .test(new ColumnId(columnFilterMode.getTableIdForFilter(catalogName, schemaName, tableName), columnName));
        }
    }

    /**
     * A filter for columns.
     */
    @FunctionalInterface
    public interface ColumnNameFilter {

        /**
         * Determine whether the named column should be included in the table's {@link Schema} definition.
         *
         * @param catalogName the name of the database catalog that contains the table; may be null if the JDBC driver does not
         *            show a schema for this table
         * @param schemaName the name of the database schema that contains the table; may be null if the JDBC driver does not
         *            show a schema for this table
         * @param tableName the name of the table
         * @param columnName the name of the column
         * @return {@code true} if the table should be included, or {@code false} if the table should be excluded
         */
        boolean matches(String catalogName, String schemaName, String tableName, String columnName);
    }

    private final FunctionalReadWriteLock lock = FunctionalReadWriteLock.reentrant();
    private final TablesById tablesByTableId;
    private final TableIds changes;
    private final boolean tableIdCaseInsensitive;
    private final RelationalMetadataFactory metadataFactory;
    private final Consumer<TableId> onDatabaseTableRemoved;

    /**
     * Create an empty set of definitions.
     *
     * @param tableIdCaseInsensitive - true if lookup is case insensitive (typical for MySQL on Windows)
     */
    public Tables(boolean tableIdCaseInsensitive) {
        this(tableIdCaseInsensitive, DefaultRelationalMetadataFactory.INSTANCE);
    }

    /**
     * Create an empty set of definitions whose tables are created by the given factory.
     *
     * @param tableIdCaseInsensitive - true if lookup is case insensitive (typical for MySQL on Windows)
     * @param metadataFactory - the factory that creates table editors; may not be null
     */
    public Tables(boolean tableIdCaseInsensitive, RelationalMetadataFactory metadataFactory) {
        this.tableIdCaseInsensitive = tableIdCaseInsensitive;
        this.metadataFactory = Objects.requireNonNull(metadataFactory, "metadataFactory");
        this.onDatabaseTableRemoved = null;
        TableMappingStorage<Table> storage = new ConcurrentMapTableMappingStorage<>();
        storage.configure(null, tableIdCaseInsensitive, TableMappingStorage.Type.TABLES);
        this.tablesByTableId = new TablesById(storage);
        this.changes = new TableIds(tableIdCaseInsensitive);
    }

    /**
     * Create an empty set of definitions with connector configuration.
     *
     * @param tableIdCaseInsensitive - true if lookup is case insensitive (typical for MySQL on Windows)
     * @param config - connector configuration for creating storage instances and the metadata factory
     */
    public Tables(boolean tableIdCaseInsensitive, RelationalDatabaseConnectorConfig config) {
        this(tableIdCaseInsensitive, config, null);
    }

    Tables(boolean tableIdCaseInsensitive, RelationalDatabaseConnectorConfig config, Consumer<TableId> onDatabaseTableRemoved) {
        this.onDatabaseTableRemoved = onDatabaseTableRemoved;
        this.tableIdCaseInsensitive = tableIdCaseInsensitive;
        this.metadataFactory = config.getRelationalMetadataFactory();
        this.tablesByTableId = new TablesById(config.createTableStorage(tableIdCaseInsensitive));
        this.changes = new TableIds(tableIdCaseInsensitive);
    }

    /**
     * Create case sensitive empty set of definitions.
     */
    public Tables() {
        this(false);
    }

    protected Tables(Tables other, boolean tableIdCaseInsensitive) {
        this(tableIdCaseInsensitive, other.metadataFactory);
        this.tablesByTableId.putAll(other.tablesByTableId);
    }

    public void clear() {
        lock.write(() -> {
            tablesByTableId.clear();
            changes.clear();
        });
    }

    /**
     * Get the underlying table storage for resource management.
     * Package-private for use by RelationalDatabaseSchema.
     *
     * @return the table storage instance
     */
    TableMappingStorage<Table> getStorage() {
        return tablesByTableId.storage;
    }

    @Override
    public Tables clone() {
        return new Tables(this, tableIdCaseInsensitive);
    }

    /**
     * Get the number of tables that are in this object.
     *
     * @return the table count
     */
    public int size() {
        return lock.read(tablesByTableId::size);
    }

    public Set<TableId> drainChanges() {
        return lock.write(() -> {
            Set<TableId> result = changes.toSet();
            changes.clear();
            return result;
        });
    }

    /**
     * Add or update the definition for the identified table.
     *
     * @param tableId the identifier of the table
     * @param columnDefs the list of column definitions; may not be null or empty
     * @param primaryKeyColumnNames the list of the column names that make up the primary key; may be null or empty
     * @param defaultCharsetName the name of the character set that should be used by default
     * @param attributes the list of attribute definitions; may not be null or empty
     * @return the previous table definition, or null if there was no prior table definition
     */
    public Table overwriteTable(TableId tableId, List<Column> columnDefs, List<String> primaryKeyColumnNames,
                                String defaultCharsetName, List<Attribute> attributes) {
        return overwriteTable(tableId, columnDefs, primaryKeyColumnNames, defaultCharsetName, null, attributes);
    }

    /**
     * Add or update the definition for the identified table.
     *
     * @param tableId the identifier for the table
     * @param columnDefs the list of column definitions; may not be null or empty
     * @param primaryKeyColumnNames the list of the column names that make up the primary key; may be null or empty
     * @param defaultCharsetName the name of the character set that should be used by default
     * @param comment the table comment; may be null
     * @param attributes the list of attribute definitions; may not be null or empty
     * @return the previous table definition, or null if there was no prior table definition
     */
    public Table overwriteTable(TableId tableId, List<Column> columnDefs, List<String> primaryKeyColumnNames,
                                String defaultCharsetName, String comment, List<Attribute> attributes) {
        return lock.write(() -> {
            Table updated = metadataFactory.tableEditor()
                    .tableId(tableId)
                    .addColumns(columnDefs)
                    .setPrimaryKeyNames(primaryKeyColumnNames)
                    .setDefaultCharsetName(defaultCharsetName)
                    .setComment(comment)
                    .addAttributes(attributes)
                    .create();

            Table existing = tablesByTableId.get(tableId);
            if (existing == null || !existing.equals(updated)) {
                // Our understanding of the table has changed ...
                changes.add(tableId);
                tablesByTableId.put(tableId, updated);
            }
            return tablesByTableId.get(tableId);
        });
    }

    /**
     * Add or update the definition for the identified table.
     *
     * @param table the definition for the table; may not be null
     * @return the previous table definition, or null if there was no prior table definition
     */
    public Table overwriteTable(Table table) {
        return lock.write(() -> {
            // keep a connector's subclass intact; only copy foreign Table implementations
            Table updated = Interner.intern(table instanceof TableImpl ? table : new TableImpl(table));
            try {
                return tablesByTableId.put(updated.id(), updated);
            }
            finally {
                changes.add(updated.id());
            }
        });
    }

    public void removeTablesForDatabase(String catalogName) {
        removeTablesForDatabase(catalogName, null);
    }

    public void removeTablesForDatabase(String catalogName, String schemaName) {
        final String catalogKey = TableId.catalogLookupKey(catalogName, tableIdCaseInsensitive);
        lock.write(() -> {
            final List<TableId> toRemove = tablesByTableId.ids().stream()
                    .filter(id -> Objects.equals(catalogKey, id.catalog()) && Objects.equals(schemaName, id.schema()))
                    .toList();
            for (TableId id : toRemove) {
                tablesByTableId.remove(id);
                changes.add(id);
                // DROP DATABASE does not emit an individual DROP TABLE event for each cached schema.
                if (onDatabaseTableRemoved != null) {
                    onDatabaseTableRemoved.accept(id);
                }
            }
        });
    }

    /**
     * Rename an existing table.
     *
     * @param existingTableId the identifier of the existing table to be renamed; may not be null
     * @param newTableId the new identifier for the table; may not be null
     * @return the previous table definition, or null if there was no prior table definition
     */
    public Table renameTable(TableId existingTableId, TableId newTableId) {
        return lock.write(() -> {
            Table existing = forTable(existingTableId);
            if (existing == null) {
                return null;
            }
            tablesByTableId.remove(existing.id());
            Table updated = existing.edit().tableId(newTableId).create();
            try {
                return tablesByTableId.put(updated.id(), updated);
            }
            finally {
                changes.add(existingTableId);
                changes.add(updated.id());
            }
        });
    }

    /**
     * Add or update the definition for the identified table.
     *
     * @param tableId the identifier of the table
     * @param changer the function that accepts the current {@link Table} and returns either the same or an updated
     *            {@link Table}; may not be null
     * @return the previous table definition, or null if there was no prior table definition
     */
    public Table updateTable(TableId tableId, Function<Table, Table> changer) {
        return lock.write(() -> {
            Table existing = tablesByTableId.get(tableId);
            Table updated = changer.apply(existing);
            if (updated != existing) {
                tablesByTableId.put(tableId, Interner.intern(updated));
            }
            changes.add(tableId);
            return existing;
        });
    }

    /**
     * Remove the definition of the identified table.
     *
     * @param tableId the identifier of the table
     * @return the existing table definition that was removed, or null if there was no prior table definition
     */
    public Table removeTable(TableId tableId) {
        return lock.write(() -> {
            changes.add(tableId);
            return tablesByTableId.remove(tableId);
        });
    }

    /**
     * Obtain the definition of the identified table.
     *
     * @param tableId the identifier of the table
     * @return the table definition, or null if there was no definition for the identified table
     */
    public Table forTable(TableId tableId) {
        return lock.read(() -> tablesByTableId.get(tableId));
    }

    /**
     * Obtain the definition of the identified table.
     *
     * @param catalogName the name of the database catalog that contains the table; may be null if the JDBC driver does not
     *            show a schema for this table
     * @param schemaName the name of the database schema that contains the table; may be null if the JDBC driver does not
     *            show a schema for this table
     * @param tableName the name of the table
     * @return the table definition, or null if there was no definition for the identified table
     */
    public Table forTable(String catalogName, String schemaName, String tableName) {
        return forTable(new TableId(catalogName, schemaName, tableName));
    }

    /**
     * Get the set of {@link TableId}s for which there is a {@link Schema}.
     *
     * @return the immutable set of table identifiers; never null
     */
    public Set<TableId> tableIds() {
        return lock.read(() -> Collect.unmodifiableSet(tablesByTableId.ids()));
    }

    /**
     * Obtain an editor for the table with the given ID. This method does not lock the set of table definitions, so use
     * with caution. The resulting editor can be used to modify the table definition, but when completed the new {@link Table}
     * needs to be added back to this object via {@link #overwriteTable(Table)}.
     *
     * @param tableId the identifier of the table
     * @return the editor for the table, or null if there is no table with the specified ID
     */
    public TableEditor editTable(TableId tableId) {
        Table table = forTable(tableId);
        return table == null ? null : table.edit();
    }

    /**
     * Obtain an editor for the table with the given ID. This method does not lock or modify the set of table definitions, so use
     * with caution. The resulting editor can be used to modify the table definition, but when completed the new {@link Table}
     * needs to be added back to this object via {@link #overwriteTable(Table)}.
     *
     * @param tableId the identifier of the table
     * @return the editor for the table, or null if there is no table with the specified ID
     */
    public TableEditor editOrCreateTable(TableId tableId) {
        Table table = forTable(tableId);
        return table == null ? metadataFactory.tableEditor().tableId(tableId) : table.edit();
    }

    @Override
    public int hashCode() {
        return tablesByTableId.hashCode();
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        }
        if (obj instanceof Tables) {
            Tables that = (Tables) obj;
            return this.tablesByTableId.equals(that.tablesByTableId);
        }
        return false;
    }

    public Tables subset(TableFilter filter) {
        if (filter == null) {
            return this;
        }
        return lock.read(() -> {
            Tables result = new Tables(tableIdCaseInsensitive, metadataFactory);
            tablesByTableId.forEach((tableId, table) -> {
                if (filter.isIncluded(tableId)) {
                    result.overwriteTable(table);
                }
            });
            return result;
        });
    }

    @Override
    public String toString() {
        return lock.read(() -> {
            StringBuilder sb = new StringBuilder();
            sb.append("Tables {");
            if (!tablesByTableId.isEmpty()) {
                sb.append(System.lineSeparator());
                tablesByTableId.forEach((tableId, table) -> {
                    sb.append("  ").append(tableId).append(": {").append(System.lineSeparator());
                    if (table instanceof TableImpl) {
                        ((TableImpl) table).toString(sb, "    ");
                    }
                    else {
                        sb.append(table.toString());
                    }
                    sb.append("  }").append(System.lineSeparator());
                });
            }
            sb.append("}");
            return sb.toString();
        });
    }

    /**
     * A map of tables by id. Table names are stored lower-case if required as per the config.
     */
    private static class TablesById {

        private final TableMappingStorage<Table> storage;

        TablesById(TableMappingStorage<Table> storage) {
            this.storage = storage;
        }

        public Set<TableId> ids() {
            return storage.keySet();
        }

        boolean isEmpty() {
            return storage.isEmpty();
        }

        public void putAll(TablesById tablesByTableId) {
            tablesByTableId.storage.forEach((tableId, table) -> storage.put(tableId, table));
        }

        public Table remove(TableId tableId) {
            return storage.remove(tableId);
        }

        public Table get(TableId tableId) {
            return storage.get(tableId);
        }

        public Table put(TableId tableId, Table updated) {
            return storage.put(tableId, updated);
        }

        int size() {
            return storage.size();
        }

        void forEach(BiConsumer<? super TableId, ? super Table> action) {
            storage.forEach(action);
        }

        void clear() {
            storage.clear();
        }

        @Override
        public int hashCode() {
            int hash = 0;
            for (TableId key : storage.keySet()) {
                Table value = storage.get(key);
                hash += (key == null ? 0 : key.hashCode()) ^ (value == null ? 0 : value.hashCode());
            }
            return hash;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            TablesById other = (TablesById) obj;

            if (storage.size() != other.storage.size()) {
                return false;
            }

            for (TableId key : storage.keySet()) {
                Table value = storage.get(key);
                Table otherValue = other.storage.get(key);
                if (!java.util.Objects.equals(value, otherValue)) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * A set of table ids. Table names are stored lower-case if required as per the config.
     */
    private static class TableIds {

        private final boolean tableIdCaseInsensitive;
        private final Set<TableId> values;

        TableIds(boolean tableIdCaseInsensitive) {
            this.tableIdCaseInsensitive = tableIdCaseInsensitive;
            this.values = new HashSet<>();
        }

        public void add(TableId tableId) {
            values.add(tableId.lookupKey(tableIdCaseInsensitive));
        }

        public Set<TableId> toSet() {
            return new HashSet<>(values);
        }

        public void clear() {
            values.clear();
        }
    }
}
