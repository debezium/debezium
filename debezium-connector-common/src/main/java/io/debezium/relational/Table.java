/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import io.debezium.DebeziumException;
import io.debezium.annotation.Immutable;

/**
 * An immutable definition of a table.
 */
@Immutable
public interface Table {
    /**
     * Obtain a table definition editor that can be used to define a table.
     *
     * @return the editor; never null
     */
    static TableEditor editor() {
        return DefaultRelationalMetadataFactory.INSTANCE.tableEditor();
    }

    /**
     * Get the identifier for this table.
     * @return the identifier; never null
     */
    TableId id();

    /**
     * The list of column names that make up the primary key for this table.
     *
     * @return the immutable list of column names that make up the primary key; never null but possibly empty
     */
    List<String> primaryKeyColumnNames();

    /**
     * Get the columns that make up the primary key for this table.
     * @return the immutable list of columns that make up the primary key; never null but possibly empty
     */
    default List<Column> primaryKeyColumns() {
        List<Column> pkColumns = primaryKeyColumnNames()
                .stream()
                .map(this::columnWithName)
                .collect(Collectors.toList());

        return Collections.unmodifiableList(pkColumns);
    }

    /**
     * Utility to obtain a copy of a list of the columns that satisfy the specified predicate.
     * @param predicate the filter predicate; may not be null
     * @return the list of columns that satisfy the predicate; never null but possibly empty
     */
    default List<Column> filterColumns(Predicate<Column> predicate) {
        return columns()
                .stream()
                .filter(predicate)
                .collect(Collectors.toList());
    }

    /**
     * The list of column names that make up this table.
     * <p>
     * Note: If feasible, call {@link #columns()} instead, e.g. if just interested in the number of columns.
     *
     * @return the immutable list of column names ; never null but possibly empty
     */
    List<String> retrieveColumnNames();

    /**
     * Get the definitions for the columns in this table, in the same order in which the table defines them.
     *
     * @return the immutable and ordered list of definitions; never null
     */
    List<Column> columns();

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
     * {@link #columnWithName(String)} matches the exact name only. The columns carry the same flag (see
     * {@link Column#isNameCaseSensitive()}).
     *
     * @return {@code true} if column names are case-sensitive; the default is {@code false}
     */
    default boolean isColumnNameCaseSensitive() {
        return false;
    }

    /**
     * Get the database-specific name of the default character set used by columns in this table.
     *
     * @return the database-specific character set name used by default in columns of this table, or {@code null} if there is no
     * such default character set name defined on the table
     */
    String defaultCharsetName();

    /**
     * Get the comment of the table.
     * @return the table comment; may be null if not set
     */
    String comment();

    /**
     * Get the attributes of the table.
     * @return the table attributes; may be null if not set
     */
    List<Attribute> attributes();

    /**
     * Get the definition for an attribute in this table with the supplied name.
     *
     * @param name the case-insensitive name of the attribute
     * @return the attribute definition, or null if there is no attribute with the given name
     */
    Attribute attributeWithName(String name);

    /**
     * Determine if the named column is part of the primary key.
     *
     * @param columnName the name of the column
     * @return {@code true} if a column exists in this table and it is part of the primary key, or {@code false} otherwise
     */
    default boolean isPrimaryKeyColumn(String columnName) {
        Column column = columnWithName(columnName);
        return column == null ? false : primaryKeyColumnNames().contains(column.name());
    }

    /**
     * Determine if the named column is auto-incremented.
     *
     * @param columnName the name of the column
     * @return {@code true} if a column exists in this table and it is auto-incremented, or {@code false} otherwise
     */
    default boolean isAutoIncremented(String columnName) {
        Column column = columnWithName(columnName);
        return column == null ? false : column.isAutoIncremented();
    }

    /**
     * Determine if the values in the named column is generated by the database.
     *
     * @param columnName the name of the column
     * @return {@code true} if a column exists in this table and its values are generated, or {@code false} otherwise
     */
    default boolean isGenerated(String columnName) {
        Column column = columnWithName(columnName);
        return column == null ? false : column.isGenerated();
    }

    /**
     * Determine if the values in the named column is optional.
     *
     * @param columnName the name of the column
     * @return {@code true} if a column exists in this table and is optional, or {@code false} otherwise
     */
    default boolean isOptional(String columnName) {
        Column column = columnWithName(columnName);
        return column == null ? false : column.isOptional();
    }

    /**
     * Return an object of the specified {@code clazz} type to allow access to a provider-specific API. If the
     * provider implementation of {@link Table} does not support the given type, a {@link DebeziumException}
     * is thrown.
     *
     * @param clazz the class the object to be returned. This is usually either the underlying class that
     *              implements {@link Table} or an interface that it implements.
     * @return an instance of the specified class
     * @throws DebeziumException if the table does not support the given type
     */
    default <T extends Table> T unwrap(Class<T> clazz) {
        if (!clazz.isInstance(this)) {
            throw new DebeziumException(
                    "Table '%s' is a %s, not a %s; was it created through the connector's RelationalMetadataFactory?".formatted(
                            id(), getClass().getSimpleName(), clazz.getSimpleName()));
        }
        return clazz.cast(this);
    }

    /**
     * Obtain an editor that contains the same information as this table definition.
     *
     * @return the editor; never null
     */
    TableEditor edit();
}
