/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.config.CommonConnectorConfig.EventConvertingFailureHandlingMode;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogDefaultValueTest;
import io.debezium.connector.binlog.BitDefaultValueTestCases.BitDefaultValueCase;
import io.debezium.connector.binlog.jdbc.BinlogDefaultValueConverter;
import io.debezium.connector.binlog.jdbc.BinlogSystemVariables.BinlogScope;
import io.debezium.connector.mariadb.antlr.MariaDbAntlrDdlParser;
import io.debezium.connector.mariadb.charset.MariaDbCharsetRegistry;
import io.debezium.connector.mariadb.jdbc.MariaDbDefaultValueConverter;
import io.debezium.connector.mariadb.jdbc.MariaDbValueConverters;
import io.debezium.connector.mariadb.util.MariaDbValueConvertersFactory;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcValueConverters.BigIntUnsignedMode;
import io.debezium.jdbc.JdbcValueConverters.DecimalMode;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.history.JsonTableChangeSerializer;
import io.debezium.relational.history.TableChanges;

/**
 * @author Chris Cranford
 */
public class DefaultValueTest extends BinlogDefaultValueTest<MariaDbValueConverters, MariaDbAntlrDdlParser> {

    @ParameterizedTest(name = "{0}")
    @MethodSource("io.debezium.connector.binlog.BitDefaultValueTestCases#mariaDbNonStrictCases")
    @FixFor("debezium/dbz#2751")
    void shouldPreserveQuotedHexDefaultsWithLeadingZeroBytes(BitDefaultValueCase testCase) {
        assertBitDefaultValue(testCase);
    }

    @ParameterizedTest(name = "{0} DEFAULT {1}, {3}")
    @MethodSource("quotedHexadecimalDefaults")
    @FixFor("debezium/dbz#2765")
    void shouldConvertQuotedHexadecimalDefaultsAsStrings(String type, String literal, String equivalentLiteral, String action) {
        assertBinaryLiteralDefault(type, literal, equivalentLiteral, action);
    }

    private static Stream<Arguments> quotedHexadecimalDefaults() {
        // Unlike 0x31, MariaDB treats X'31' as the string '1', also in a numeric context
        return withDdlActions(Stream.of(
                Arguments.of("INT", "X'31'", "'1'"),
                Arguments.of("DOUBLE", "X'312E35'", "'1.5'")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unknownApproximateBitDefaults")
    @FixFor("debezium/dbz#2751")
    void shouldKeepOutOfRangeApproximateBitDefaultsUnknown(BitDefaultValueCase testCase) {
        assertBitDefaultValue(testCase);

        final var tableId = new TableId(null, null, "bit_defaults");
        final var column = tables.forTable(tableId).columnWithName("bits");
        assertThat(column.hasDefaultValue()).isTrue();
        assertThat(column.defaultValueExpression()).isEmpty();
        assertThat(column.isOptional()).isEqualTo(testCase.nullable());

        parser.parse("ALTER TABLE bit_defaults ALTER COLUMN bits SET DEFAULT b'1'", tables);

        final var restoredTable = tables.forTable(tableId);
        assertThat(restoredTable.columnWithName("bits").defaultValueExpression()).contains("1");
        assertThat(getColumnSchema(restoredTable, "bits").defaultValue())
                .isEqualTo(new byte[]{ 1, 0, 0, 0, 0, 0, 0, 0 });
        assertThat(getColumnSchema(restoredTable, "bits").isOptional()).isEqualTo(testCase.nullable());
    }

    private static Stream<BitDefaultValueCase> unknownApproximateBitDefaults() {
        return Stream.of("1e30", "+1E30", "18446744073709551615e0", "9223372036854775807e0",
                "-1e30", "-9223372036854777856e0", "1e309", "-1e309")
                .flatMap(literal -> Stream.of("create-table", "add-column", "modify-column", "alter-default")
                        .flatMap(action -> Stream.of(false, true)
                                .map(nullable -> new BitDefaultValueCase(literal + ", " + action + ", nullable=" + nullable,
                                        64, literal, action, "NULL", nullable))));
    }

    @Test
    @FixFor("debezium/dbz#2751")
    void shouldPreserveUnknownApproximateBitDefaultsInSchemaHistory() {
        parser.parse("CREATE TABLE unknown_defaults ("
                + "required_value BIT(64) NOT NULL DEFAULT 1e30, "
                + "optional_value BIT(64) NULL DEFAULT -1e30)", tables);
        final var table = tables.forTable(new TableId(null, null, "unknown_defaults"));
        final var serializer = new JsonTableChangeSerializer();

        final var restoredTable = serializer.deserialize(serializer.serialize(new TableChanges().create(table)), true)
                .iterator().next().getTable();

        assertThat(restoredTable).isEqualTo(table);
        assertThat(getColumnSchema(restoredTable, "required_value").defaultValue()).isNull();
        assertThat(getColumnSchema(restoredTable, "required_value").isOptional()).isFalse();
        assertThat(getColumnSchema(restoredTable, "optional_value").defaultValue()).isNull();
        assertThat(getColumnSchema(restoredTable, "optional_value").isOptional()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2751")
    void shouldClearBitDefaultForUnknownExpression() {
        final var tableId = new TableId(null, null, "unknown_defaults");
        parser.parse("CREATE TABLE unknown_defaults (v BIT(8) DEFAULT b'1')", tables);
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNotNull();

        parser.parse("ALTER TABLE unknown_defaults ALTER COLUMN v SET DEFAULT (1 + 1)", tables);

        assertThat(tables.forTable(tableId).columnWithName("v").defaultValueExpression()).isEmpty();
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = { "a", "`a`" })
    @FixFor("debezium/dbz#2751")
    void shouldKeepColumnReferenceDefaultsUnknown(String reference) {
        assertColumnReferenceDefaultsUnknown(reference);
    }

    @ParameterizedTest
    @ValueSource(strings = { "ANSI_QUOTES", "ANSI" })
    @FixFor("debezium/dbz#2751")
    void shouldKeepDoubleQuotedColumnReferenceDefaultsUnknown(String sqlMode) {
        parser.systemVariables().setVariable(BinlogScope.SESSION, "sql_mode", sqlMode);

        assertColumnReferenceDefaultsUnknown("\"a\"");
    }

    private void assertColumnReferenceDefaultsUnknown(String reference) {
        final var tableId = new TableId(null, null, "reference_defaults");
        parser.parse("CREATE TABLE reference_defaults (a BIT(8) DEFAULT b'101', v BIT(8) DEFAULT " + reference + ")", tables);
        assertThat(tables.forTable(tableId).columnWithName("v").defaultValueExpression()).isEmpty();
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNull();

        parser.parse("ALTER TABLE reference_defaults ALTER COLUMN v SET DEFAULT b'1'", tables);
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNotNull();
        parser.parse("ALTER TABLE reference_defaults ALTER COLUMN v SET DEFAULT " + reference, tables);

        assertThat(tables.forTable(tableId).columnWithName("v").defaultValueExpression()).isEmpty();
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNull();
    }

    @ParameterizedTest(name = "{0} DEFAULT {1}, sql_mode={2}")
    @MethodSource("columnReferenceDefaults")
    @FixFor("debezium/dbz#3232")
    void shouldKeepColumnReferenceDefaultsUnknownForAnyType(String type, String reference, String sqlMode, String literal) {
        if (sqlMode != null) {
            parser.systemVariables().setVariable(BinlogScope.SESSION, "sql_mode", sqlMode);
        }
        final var tableId = new TableId(null, null, "reference_defaults");
        parser.parse("CREATE TABLE reference_defaults (a " + type + " NOT NULL DEFAULT " + literal
                + ", v " + type + " NOT NULL DEFAULT " + reference + ")", tables);
        assertThat(tables.forTable(tableId).columnWithName("v").defaultValueExpression()).isEmpty();
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNull();
        assertThat(getColumnSchema(tables.forTable(tableId), "a").defaultValue()).isNotNull();

        parser.parse("ALTER TABLE reference_defaults ALTER COLUMN v SET DEFAULT " + literal, tables);
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNotNull();
        parser.parse("ALTER TABLE reference_defaults ALTER COLUMN v SET DEFAULT " + reference, tables);

        assertThat(tables.forTable(tableId).columnWithName("v").defaultValueExpression()).isEmpty();
        assertThat(getColumnSchema(tables.forTable(tableId), "v").defaultValue()).isNull();
    }

    private static Stream<Arguments> columnReferenceDefaults() {
        return Stream.of(
                Arguments.of("INT", "`a`", null, "1"),
                Arguments.of("VARCHAR(255)", "`a`", null, "'x'"),
                Arguments.of("INT", "\"a\"", "ANSI_QUOTES", "1"),
                Arguments.of("VARCHAR(255)", "\"a\"", "ANSI_QUOTES", "'x'"));
    }

    @Test
    @FixFor("debezium/dbz#3232")
    void shouldIgnoreColumnReferenceDefaultsStoredByOlderSchemaHistory() {
        parser.parse("CREATE TABLE reference_defaults (v INT NOT NULL, s VARCHAR(255) NOT NULL)", tables);
        final var table = tables.forTable(new TableId(null, null, "reference_defaults"));
        final var recovered = table.edit()
                .updateColumn(table.columnWithName("v").edit().defaultValueExpression("`a`").create())
                .updateColumn(table.columnWithName("s").edit().defaultValueExpression("`b`").create())
                .create();

        assertThat(getColumnSchema(recovered, "v").defaultValue()).isNull();
        // character types keep the stored text, as a backtick-wrapped string is a valid default
        assertThat(getColumnSchema(recovered, "s").defaultValue()).isEqualTo("`b`");
    }

    @Test
    @FixFor("debezium/dbz#3232")
    void shouldKeepBacktickWrappedStringDefaultsOnCharacterTypes() {
        parser.parse("CREATE TABLE backtick_defaults (s VARCHAR(10) DEFAULT '`x`', e ENUM('`a`','b') DEFAULT '`a`')", tables);
        final var table = tables.forTable(new TableId(null, null, "backtick_defaults"));

        assertThat(getColumnSchema(table, "s").defaultValue()).isEqualTo("`x`");
        assertThat(getColumnSchema(table, "e").defaultValue()).isEqualTo("`a`");
    }

    @Override
    protected MariaDbAntlrDdlParser getDdlParser() {
        return new MariaDbAntlrDdlParser(true, false, true, Tables.TableFilter.includeAll(), new MariaDbCharsetRegistry());
    }

    @Override
    protected MariaDbValueConverters getValueConverter(DecimalMode decimalMode,
                                                       TemporalPrecisionMode temporalPrecisionMode,
                                                       BigIntUnsignedMode bigIntUnsignedMode,
                                                       BinaryHandlingMode binaryHandlingMode) {
        return new MariaDbValueConvertersFactory().create(
                RelationalDatabaseConnectorConfig.DecimalHandlingMode.parse(decimalMode.name()),
                temporalPrecisionMode,
                BinlogConnectorConfig.BigIntUnsignedHandlingMode.parse(bigIntUnsignedMode.name()),
                binaryHandlingMode,
                EventConvertingFailureHandlingMode.WARN);
    }

    @Override
    protected BinlogDefaultValueConverter getDefaultValueConverter(MariaDbValueConverters valueConverters) {
        return new MariaDbDefaultValueConverter(valueConverters);
    }
}
