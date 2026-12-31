/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import io.debezium.common.annotation.Incubating;

/**
 * The case-sensitive counterpart of {@link DefaultRelationalMetadataFactory}: every table and column it creates has
 * case-sensitive column names, so columns whose names differ only by case, such as {@code Id} and {@code id}, are
 * distinct, and column lookups match the exact name only. Tables keep the mode through {@link Table#edit()}.
 * <p>
 * It serves engines whose column names are always case-sensitive, and it is how code outside this package obtains
 * case-sensitive editors, whose constructors are protected. For example, the SQL Server connector uses it for the
 * tables of databases with a case-sensitive collation.
 */
@Incubating
public final class CaseSensitiveRelationalMetadataFactory implements RelationalMetadataFactory {

    public static final CaseSensitiveRelationalMetadataFactory INSTANCE = new CaseSensitiveRelationalMetadataFactory();

    private CaseSensitiveRelationalMetadataFactory() {
    }

    @Override
    public ColumnEditor columnEditor() {
        return new ColumnEditorImpl().nameCaseSensitive(true);
    }

    @Override
    public TableEditor tableEditor() {
        return new TableEditorImpl(true);
    }
}
