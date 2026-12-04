/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb.jdbc;

import java.util.Optional;

import io.debezium.connector.binlog.jdbc.BinlogDefaultValueConverter;
import io.debezium.relational.Column;

/**
 * @author Chris Cranford
 */
public class MariaDbDefaultValueConverter extends BinlogDefaultValueConverter {
    public MariaDbDefaultValueConverter(MariaDbValueConverters valueConverter) {
        super(valueConverter);
    }

    @Override
    public Optional<Object> parseDefaultValue(Column column, String defaultValueExpression) {
        // Schema history written by 3.7 and earlier stores DEFAULT `col` as the quoted column name
        if (defaultValueExpression != null && defaultValueExpression.length() > 1
                && defaultValueExpression.startsWith("`") && defaultValueExpression.endsWith("`")) {
            return Optional.empty();
        }
        return super.parseDefaultValue(column, defaultValueExpression);
    }
}
