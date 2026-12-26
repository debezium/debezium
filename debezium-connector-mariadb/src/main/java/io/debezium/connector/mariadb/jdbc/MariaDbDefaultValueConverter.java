/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb.jdbc;

import java.sql.Types;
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
        // Schema history written by 3.7 and earlier stores DEFAULT `col` as the quoted column name.
        // Character types (incl. ENUM/SET) are skipped: a backtick-wrapped text is a valid default there.
        if (!isCharacterType(column.jdbcType()) && defaultValueExpression != null && defaultValueExpression.length() > 1
                && defaultValueExpression.startsWith("`") && defaultValueExpression.endsWith("`")) {
            return Optional.empty();
        }
        return super.parseDefaultValue(column, defaultValueExpression);
    }

    private static boolean isCharacterType(int jdbcType) {
        return jdbcType == Types.CHAR || jdbcType == Types.VARCHAR || jdbcType == Types.LONGVARCHAR
                || jdbcType == Types.NCHAR || jdbcType == Types.NVARCHAR || jdbcType == Types.LONGNVARCHAR;
    }
}
