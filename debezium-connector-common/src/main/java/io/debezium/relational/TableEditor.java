/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import java.util.List;
import java.util.stream.Collectors;

import io.debezium.DebeziumException;
import io.debezium.annotation.NotThreadSafe;

/**
 * An editor for {@link Table} instances, normally obtained from a {@link Tables} instance.
 *
 * @author Randall Hauch
 */
@NotThreadSafe
public interface TableEditor {

    /**
     * Create a new editor that does nothing.
     *
     * @param id the table's identifier; may not be null
     * @return the editor; never null
     */
    static TableEditor noOp(TableId id) {
        return new NoOpTableEditorImpl().tableId(id);
    }

    /**
     * Get the identifier for this table.
     *
     * @return the table identifier; may be null if not set
     */
    TableId tableId();

    /**
     * Set the table identifier.
     *
     * @param tableId the table identifier
     * @return this editor so callers can chain methods together
     */
    TableEditor tableId(TableId tableId);

    /**
     * Get the definitions for the columns in this table. The resulting list should not be modified directly;
     * instead, the column definitions should be defined with {@link #addColumns(Column...)},
     * {@link #addColumns(Iterable)}, {@link #setColumns(Column...)}, {@link #setColumns(Iterable)}, or
     * {@link #removeColumn(String)}.
     *
     * @return the ordered list of definitions; never null
     */
    List<Column> columns();

    /**
     * Get the names of the columns in this table. The resulting list should not be modified directly;
     * instead, the column definitions should be defined with {@link #addColumns(Column...)},
     * {@link #addColumns(Iterable)}, {@link #setColumns(Column...)}, {@link #setColumns(Iterable)}, or
     * {@link #removeColumn(String)}.
     *
     * @return the ordered list of column names; never null
     */
    default List<String> columnNames() {
        return columns().stream().map(Column::name).collect(Collectors.toList());
    }

    /**
     * Get the definition for the column in this table with the supplied name. The case of the supplied name does not matter,
     * unless the column names of this table are case-sensitive (see {@link #isColumnNameCaseSensitive()}), where only a
     * column with exactly that name matches.
     *
     * @param name the name of the column
     * @return the column definition, or null if there is no column with the given name
     */
    Column columnWithName(String name);

    /**
     * Determine whether the column names of this table are case-sensitive, so that columns whose names differ only by case,
     * such as {@code Id} and {@code id} in a SQL Server database with a case-sensitive collation, are distinct columns, and
     * {@link #columnWithName(String)} matches the exact name only. The mode is fixed when the editor is created, and the
     * columns added to it carry the same flag (see {@link Column#isNameCaseSensitive()}).
     *
     * @return {@code true} if column names are case-sensitive; the default is {@code false}
     */
    default boolean isColumnNameCaseSensitive() {
        return false;
    }

    /**
     * The list of column names that make up the primary key for this table. The resulting list should not be modified directly;
     * instead, the set of primary key names should be defined with {@link #setPrimaryKeyNames(String...)}.
     *
     * @return the list of column names that make up the primary key; never null but possibly empty
     */
    List<String> primaryKeyColumnNames();

    /**
     * Determine whether this table has a primary key.
     * @return {@code true} if this table has at least one {@link #primaryKeyColumnNames() primary key column}, or {@code false}
     * if there are no primary key columns
     */
    default boolean hasPrimaryKey() {
        return !primaryKeyColumnNames().isEmpty();
    }

    /**
     * Add one columns to this table, regardless of the {@link Column#position() position} of the supplied
     * columns. However, if an existing column definition matches a supplied column, the new column definition will replace
     * the existing column definition.
     *
     * @param column the definition for the column to be added
     * @return this editor so callers can chain methods together
     */
    default TableEditor addColumn(Column column) {
        return addColumns(column);
    }

    /**
     * Add one or more columns to this table, regardless of the {@link Column#position() position} of the supplied
     * columns. However, if an existing column definition matches a supplied column, the new column definition will replace
     * the existing column definition.
     *
     * @param columns the definitions for the columns to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor addColumns(Column... columns);

    /**
     * Add one or more columns to the end of this table's list of columns, regardless of the {@link Column#position()
     * position} of the supplied columns. However, if an existing column definition matches a supplied column, the new column
     * definition will replace the existing column definition.
     *
     * @param columns the definitions for the columns to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor addColumns(Iterable<Column> columns);

    /**
     * Set this table's column definitions. The table's primary key columns may be removed as a result of this method if they
     * refer to columns that are not in the supplied list of column definitions.
     *
     * @param columns the definitions for the columns to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor setColumns(Column... columns);

    /**
     * Set this table's column definitions. The table's primary key columns may be removed as a result of this method if they
     * refer to columns that are not in the supplied list of column definitions.
     *
     * @param columns the definitions for the columns to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor setColumns(Iterable<Column> columns);

    /**
     * Remove the column with the given name. This method does nothing if no such column exists.
     *
     * @param columnName the name of the column to be removed
     * @return this editor so callers can chain methods together
     */
    TableEditor removeColumn(String columnName);

    /**
     * Update the column with the given name. The existing column definition with the name as the column provided
     * is replaced with the new one.
     *
     * @param column the new column definition
     * @return this editor so callers can chain methods together
     */
    TableEditor updateColumn(Column column);

    /**
     * Reorder the column with the given name to be positioned after the designated column. If {@code afterColumnName} is null,
     * the column will be moved to the first column.
     *
     * @param columnName the name of the column to be removed
     * @param afterColumnName the name of the column after which the moved column is to be positioned; may be null if the column
     *            is to be moved to the first column
     * @return this editor so callers can chain methods together
     */
    TableEditor reorderColumn(String columnName, String afterColumnName);

    /**
     * Rename the column with the given name to the new specified name.
     *
     * @param existingName the existing name of the column to be renamed; may not be null
     * @param newName the new name of the column; may not be null
     * @return this editor so callers can chain methods together
     */
    TableEditor renameColumn(String existingName, String newName);

    /**
     * Set the columns that make up this table's primary key.
     *
     * @param pkColumnNames the names of this tables columns that make up the primary key
     * @return this editor so callers can chain methods together
     * @throws IllegalArgumentException if a name does not correspond to an existing column
     */
    TableEditor setPrimaryKeyNames(String... pkColumnNames);

    /**
     * Set the columns that make up this table's primary key.
     *
     * @param pkColumnNames the names of this tables columns that make up the primary key
     * @return this editor so callers can chain methods together
     * @throws IllegalArgumentException if a name does not correspond to an existing column
     */
    TableEditor setPrimaryKeyNames(List<String> pkColumnNames);

    /**
     * Sets this table's primary key to contain all columns, ensuring that all values are unique within the table.
     * This is analogous to calling {@code setPrimaryKeyNames(columnNames())} except that the primary key is updated
     * when columns are added or removed.
     *
     * @return this editor so callers can chain methods together
     * @throws IllegalArgumentException if a name does not correspond to an existing column
     */
    TableEditor setUniqueValues();

    /**
     * Set the name of the character set that should be used by default in the columns that require a character set but have
     * not defined one.
     * @param charsetName the name of the character set that should be used by default
     * @return this editor so callers can chain methods together
     */
    TableEditor setDefaultCharsetName(String charsetName);

    /**
     * Set the comment of the table
     * @param comment table comment
     * @return this editor so callers can chain methods together
     */
    TableEditor setComment(String comment);

    /**
     * Get the name of the character set that should be used by default in the columns of this table.
     * @return the default character set name, or null if none has been set
     */
    String defaultCharsetName();

    /**
     * Get the comment of the table.
     * @return the comment, or null if none has been set
     */
    String comment();

    /**
     * Determine if a {@link #setDefaultCharsetName(String) default character set} has been set on this table.
     * @return {@code true} if this has a default character set, or {@code false} if one has not yet been set
     */
    boolean hasDefaultCharsetName();

    /**
     * Determine if a {@link #setComment(String) comment} has been set on this table.
     * @return {@code true} if this has a comment, or {@code false} if one has not yet been set
     */
    boolean hasComment();

    /**
     * Determine whether this table's primary key contains all columns (via {@link #setUniqueValues()}) such that all rows
     * within the table are unique.
     * @return {@code true} if {@link #setUniqueValues()} was last called on this table, or {@code false} otherwise
     */
    boolean hasUniqueValues();

    /**
     * Get the definitions for the attributes in this table. The resulting list should not be modified directly;
     * instead, the attributes definitions should be defined with {@link #addAttribute(Attribute)} or
     * {@link #removeAttribute(String)}.
     *
     * @return the list of attribute definitions; never null
     */
    List<Attribute> attributes();

    /**
     * Get the definition for the attribute in this table with the supplied name. The case of the supplied name does not matter.
     *
     * @param attributeName the attribute name
     * @return the attribute definition; or null if no attribute exists with the given name
     */
    Attribute attributeWithName(String attributeName);

    /**
     * Add a new attribute to this table.
     *
     * @param attribute the definition for the attribute to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor addAttribute(Attribute attribute);

    /**
     * Add attributes to this table.
     *
     * @param attributes the list of attribute definitions to be added
     * @return this editor so callers can chain methods together
     */
    TableEditor addAttributes(List<Attribute> attributes);

    /**
     * Remove an attribute from this table.
     *
     * @param attributeName the name of the attribute to be removed
     * @return this editor so callers can chain methods togethe
     */
    TableEditor removeAttribute(String attributeName);

    /**
     * Obtain an immutable table definition representing the current state of this editor. This editor can be reused
     * after this method, since the resulting table definition no longer refers to any of the data used in this editor.
     *
     * @return the immutable table definition; never null
     */
    Table create();

    /**
     * Return an object of the specified {@code clazz} type to allow access to a provider-specific API. If the
     * provider implementation of {@link TableEditor} does not support the given type, a {@link DebeziumException}
     * is thrown.
     *
     * @param clazz the class the object to be returned. This is usually either the underlying class that
     *              implements {@link TableEditor} or an interface that it implements.
     * @return an instance of the specified class
     * @throws DebeziumException if the table editor does not support the given type
     */
    default <T extends TableEditor> T unwrap(Class<T> clazz) {
        if (!clazz.isInstance(this)) {
            throw new DebeziumException(
                    "TableEditor '%s' is a %s, not a %s; was it created through the connector's RelationalMetadataFactory?".formatted(
                            tableId(), getClass().getSimpleName(), clazz.getSimpleName()));
        }
        return clazz.cast(this);
    }
}
