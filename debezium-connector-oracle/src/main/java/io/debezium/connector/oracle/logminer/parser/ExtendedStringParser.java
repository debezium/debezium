/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.parser;

import io.debezium.relational.Table;
import io.debezium.text.ParsingException;

/**
 * @author Chris Cranford
 */
public class ExtendedStringParser extends AbstractSingleColumnSqlRedoPreambleParser {

    private static final String STMT_PREFIX = " Stmt := '";
    private static final String STMT_SUFFIX = "';";
    private static final String UPDATE = "update ";
    private static final String SET = " set ";
    private static final String AND_SEPARATOR = " " + AND + " ";
    private static final String OR_SEPARATOR = " " + OR + " ";
    private static final String FOR_UPDATE_SEPARATOR = " " + FOR_UPDATE;

    @Override
    protected void parseInternal(String sql, Table table) {
        // We want to trim as the end of the SQL often has newlines
        sql = sql.trim();

        int startIndex = 0;
        startsWithAtIndexThrow(DECLARE, startIndex, sql);

        startIndex = indexOfThrow(BEGIN, sql, startIndex);

        startIndex = indexOfThrow(STMT_PREFIX, sql, startIndex);
        startIndex += STMT_PREFIX.length();

        if (!sql.endsWith(STMT_SUFFIX)) {
            throw new IllegalStateException("Expected 32K_BEGIN to end with \"';\": '" + sql + "'");
        }

        // We know the boundary for the UPDATE statement.
        final String update = sql.substring(startIndex, sql.length() - STMT_SUFFIX.length()).replace("''", "'");

        startIndex = 0;
        if (startsWithAtIndexThrow(UPDATE, startIndex, update)) {
            startIndex += UPDATE.length();
        }

        // Parse schema and table
        startIndex = parseQuotedValue(update, startIndex, value -> this.schemaName = value);
        startIndex = parseQuotedValue(update, startIndex, value -> this.tableName = value);

        startIndex = indexOfThrow(SET, update, startIndex) + SET.length();

        startIndex = parseQuotedValue(update, startIndex, value -> this.columnName = value);

        if (startsWithAtIndexThrow(" = ", startIndex, update)) {
            startIndex += 3;
        }

        // Expect a ":VAR" syntax
        if (startsWithAtIndexThrow(":", startIndex, update)) {
            startIndex = update.indexOf(" ", startIndex); // advance to the next space
            if (startsWithAtIndexThrow(" ", startIndex, update)) {
                startIndex += 1;
            }
        }

        if (startsWithAtIndexThrow(WHERE, startIndex, update)) {
            startIndex += WHERE.length();
        }

        parseWhereClause(update, startIndex, table);

        ParserUtils.setColumnUnavailableValues(columnValues, table);
    }

    /**
     * LogMiner embeds the update statement as a PL/SQL string literal, but does not escape single quotes
     * within the where-clause values beforehand. Once the PL/SQL string literal is unescaped, a value
     * such as {@code a'b} appears as {@code 'a'b'}, so a single quote cannot be used on its own to detect
     * the end of a value. Instead, the closing quote is the first single quote that is followed by the
     * end of the statement or by the start of the next where-clause condition.
     */
    @Override
    protected int parseColumnValue(String sql, int index, int columnIndex) {
        if (index >= sql.length() || sql.charAt(index) != '\'') {
            return super.parseColumnValue(sql, index, columnIndex);
        }

        for (int i = index + 1; i < sql.length(); ++i) {
            if (sql.charAt(i) == '\'' && isWhereClauseValueBoundary(sql, i + 1)) {
                final String value = sql.substring(index + 1, i);
                if (!value.equalsIgnoreCase("null")) {
                    columnValues[columnIndex] = value;
                }
                return i + 1;
            }
        }

        throw new ParsingException(null, "Failed to find the end of the column value at index " + index + ": " + sql);
    }

    /**
     * Checks whether the given position marks the end of a where-clause value, which is either the end
     * of the statement, optionally terminated by a semicolon, the start of another condition, or the {@code for update} clause.
     *
     * @param sql the SQL being parsed
     * @param index the position immediately after a candidate closing single quote
     * @return true if the position marks the end of a where-clause value, false otherwise
     */
    private static boolean isWhereClauseValueBoundary(String sql, int index) {
        if (index == sql.length() || (index == sql.length() - 1 && sql.charAt(index) == ';')) {
            return true;
        }
        if (sql.startsWith(AND_SEPARATOR, index)) {
            return isColumnReference(sql, index + AND_SEPARATOR.length());
        }
        if (sql.startsWith(OR_SEPARATOR, index)) {
            return isColumnReference(sql, index + OR_SEPARATOR.length());
        }
        return sql.startsWith(FOR_UPDATE_SEPARATOR, index);
    }

    /**
     * Checks whether a column reference, either {@code "COLUMN"} or {@code alias."COLUMN"}, starts at the given position.
     *
     * @param sql the SQL being parsed
     * @param index the position to check
     * @return true if a column reference starts at the position, false otherwise
     */
    private static boolean isColumnReference(String sql, int index) {
        int i = index;
        while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_')) {
            i++;
        }
        if (i > index && i < sql.length() && sql.charAt(i) == '.') {
            i++;
        }
        else if (i > index) {
            return false;
        }
        return i < sql.length() && sql.charAt(i) == '"';
    }

    @Override
    protected LogMinerDmlEntry createDmlEntryForColumnValues(Object[] columnValues) {
        return LogMinerDmlEntryImpl.forExtendedString(columnValues);
    }
}
