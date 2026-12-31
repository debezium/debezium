/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

/**
 * A test factory that builds the tables of the catalog {@value #CASE_SENSITIVE_CATALOG} in the case-sensitive mode and all
 * other tables in the default mode, like a connector that chooses the mode per database.
 */
public class CatalogCaseSensitiveRelationalMetadataFactory implements RelationalMetadataFactory {

    public static final String CASE_SENSITIVE_CATALOG = "cs";
    public static final CatalogCaseSensitiveRelationalMetadataFactory INSTANCE = new CatalogCaseSensitiveRelationalMetadataFactory();

    @Override
    public ColumnEditor columnEditor() {
        return DefaultRelationalMetadataFactory.INSTANCE.columnEditor();
    }

    @Override
    public TableEditor tableEditor() {
        return DefaultRelationalMetadataFactory.INSTANCE.tableEditor();
    }

    @Override
    public ColumnEditor columnEditor(TableId tableId) {
        return isCaseSensitive(tableId)
                ? CaseSensitiveRelationalMetadataFactory.INSTANCE.columnEditor()
                : DefaultRelationalMetadataFactory.INSTANCE.columnEditor();
    }

    @Override
    public TableEditor tableEditor(TableId tableId) {
        return isCaseSensitive(tableId)
                ? CaseSensitiveRelationalMetadataFactory.INSTANCE.tableEditor(tableId)
                : DefaultRelationalMetadataFactory.INSTANCE.tableEditor(tableId);
    }

    private static boolean isCaseSensitive(TableId tableId) {
        return CASE_SENSITIVE_CATALOG.equals(tableId.catalog());
    }
}
