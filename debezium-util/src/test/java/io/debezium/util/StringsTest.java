/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.text.ParsingException;

/**
 * @author Randall Hauch
 * @author Horia Chiorean
 */
public class StringsTest {

    public void compareSeparatedLines(Object... lines) {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        PrintStream stream = new PrintStream(content);
        for (Object line : lines) {
            stream.println(line);
        }
        List<String> actualLines = Strings.splitLines(content.toString());
        assertArrayEquals(lines, actualLines.toArray());
    }

    @Test
    public void splitLinesShouldWorkCorrectly() {
        compareSeparatedLines("Line 1", "Line 2", "Line 3", "Line 4");
    }

    @Test
    public void setLengthShouldTruncateStringsThatAreTooLong() {
        assertEquals("This is the st", Strings.setLength("This is the string", 14, ' '));
    }

    @Test
    public void setLengthShouldAppendCharacterForStringsThatAreTooShort() {
        assertEquals("This      ", Strings.setLength("This", 10, ' '));
    }

    @Test
    public void setLengthShouldNotRemoveLeadingWhitespace() {
        assertEquals(" This     ", Strings.setLength(" This", 10, ' '));
        assertEquals("\tThis     ", Strings.setLength("\tThis", 10, ' '));
    }

    @Test
    public void setLengthShouldAppendCharacterForEmptyStrings() {
        assertEquals("          ", Strings.setLength("", 10, ' '));
    }

    @Test
    public void setLengthShouldAppendCharacterForNullStrings() {
        assertEquals("          ", Strings.setLength(null, 10, ' '));
    }

    @Test
    public void setLengthShouldReturnStringsThatAreTheDesiredLength() {
        assertEquals("This is the string", Strings.setLength("This is the string", 18, ' '));
    }

    @Test
    public void justifyLeftShouldTruncateStringsThatAreTooLong() {
        assertEquals("This is the st", Strings.justifyLeft("This is the string", 14, ' '));
    }

    @Test
    public void justifyLeftShouldAppendCharacterForStringsThatAreTooShort() {
        assertEquals("This      ", Strings.justifyLeft("This", 10, ' '));
    }

    @Test
    public void justifyLeftShouldRemoveLeadingWhitespace() {
        assertEquals("This      ", Strings.justifyLeft(" This", 10, ' '));
        assertEquals("This      ", Strings.justifyLeft("\tThis", 10, ' '));
    }

    @Test
    public void justifyLeftShouldAppendCharacterForEmptyStrings() {
        assertEquals("          ", Strings.justifyLeft("", 10, ' '));
    }

    @Test
    public void justifyLeftShouldAppendCharacterForNullStrings() {
        assertEquals("          ", Strings.justifyLeft(null, 10, ' '));
    }

    @Test
    public void justifyLeftShouldReturnStringsThatAreTheDesiredLength() {
        assertEquals("This is the string", Strings.justifyLeft("This is the string", 18, ' '));
    }

    @Test
    public void justifyRightShouldTruncateStringsThatAreTooLong() {
        assertEquals(" is the string", Strings.justifyRight("This is the string", 14, ' '));
    }

    @Test
    public void justifyRightShouldPrependCharacterForStringsThatAreTooShort() {
        assertEquals("      This", Strings.justifyRight("This", 10, ' '));
    }

    @Test
    public void justifyRightShouldPrependCharacterForEmptyStrings() {
        assertEquals("          ", Strings.justifyRight("", 10, ' '));
    }

    @Test
    public void justifyRightShouldPrependCharacterForNullStrings() {
        assertEquals("          ", Strings.justifyRight(null, 10, ' '));
    }

    @Test
    public void justifyRightShouldReturnStringsThatAreTheDesiredLength() {
        assertEquals("This is the string", Strings.justifyRight("This is the string", 18, ' '));
    }

    @Test
    public void justifyCenterShouldTruncateStringsThatAreTooLong() {
        assertEquals("This is the st", Strings.justifyCenter("This is the string", 14, ' '));
    }

    @Test
    public void justifyCenterShouldPrependAndAppendSameNumberOfCharacterForStringsThatAreTooShortButOfAnEvenLength() {
        assertEquals("   This   ", Strings.justifyCenter("This", 10, ' '));
    }

    @Test
    public void justifyCenterShouldPrependOneMoreCharacterThanAppendingForStringsThatAreTooShortButOfAnOddLength() {
        assertEquals("   Thing  ", Strings.justifyCenter("Thing", 10, ' '));
    }

    @Test
    public void justifyCenterShouldPrependCharacterForEmptyStrings() {
        assertEquals("          ", Strings.justifyCenter("", 10, ' '));
    }

    @Test
    public void justifyCenterShouldPrependCharacterForNullStrings() {
        assertEquals("          ", Strings.justifyCenter(null, 10, ' '));
    }

    @Test
    public void justifyCenterShouldReturnStringsThatAreTheDesiredLength() {
        assertEquals("This is the string", Strings.justifyCenter("This is the string", 18, ' '));
    }

    @Test
    public void replaceVariablesShouldReplaceVariableThatHaveSameCase() {
        assertReplacement("some ${v1} text", vars("v1", "abc"), "some abc text");
        assertReplacement("some ${v1} text", vars("v1", "abc", "V1", "ABC"), "some abc text");
        assertReplacement("some ${v1:other} text", vars("V1", "ABC"), "some other text");
    }

    @Test
    public void replaceVariablesShouldNotReplaceVariableThatHasNoDefaultAndIsNotFound() {
        assertReplacement("some ${varName} text", vars("v1", "value1"), "some ${varName} text");
        assertReplacement("some${varName}text", vars("v1", "value1"), "some${varName}text");
        assertReplacement("${varName}", vars("v1", "value1"), "${varName}");
    }

    @Test
    public void replaceVariablesShouldReplaceVariablesWithNoDefault() {
        assertReplacement("${varName}", vars("varName", "replaced"), "replaced");
        assertReplacement("some${varName}text", vars("varName", "replaced"), "somereplacedtext");
        assertReplacement("some ${varName} text", vars("varName", "replaced"), "some replaced text");
        assertReplacement("some ${var1,var2,var3:other} text", vars("var1", "replaced"), "some replaced text");
        assertReplacement("some ${var1,var2,var3:other} text", vars("v1", "replaced", "var2", "new"), "some new text");
        assertReplacement("some ${var1,var2,var3:other} text", vars("v1", "replaced", "var3", "new"), "some new text");
    }

    @Test
    public void replaceVariablesShouldReplaceVariablesWithDefaultWhenNoReplacementIsFound() {
        assertReplacement("some${varName:other}text", vars("v1", "replaced"), "someothertext");
        assertReplacement("some ${varName:other} text", vars("v1", "replaced"), "some other text");
        assertReplacement("some ${var1,var2,var3:other} text", vars("var10", "replaced"), "some other text");
        assertReplacement("some ${var1,var2,var3:other} text", vars("var10", "replaced", "var11", "new"), "some other text");
    }

    @Test
    @FixFor("debezium/dbz#2718")
    public void replaceVariablesShouldSupportDefaultValuesContainingColons() {
        assertReplacement("${DB_HOST:localhost:3306}", vars(), "localhost:3306");
        assertReplacement("jdbc:mysql://${DB_HOST:localhost:3306}/mydb", vars(), "jdbc:mysql://localhost:3306/mydb");
        assertReplacement("${URL:http://localhost:8080/api}", vars(), "http://localhost:8080/api");
        assertReplacement("some ${var1,var2:localhost:5432} text", vars(), "some localhost:5432 text");
        assertReplacement("some ${var1,var2:localhost:5432} text", vars("var1", "remote:9999"), "some remote:9999 text");
    }

    @Test
    @FixFor("debezium/dbz#2718")
    public void replaceVariablesShouldSupportEmptyDefaultValue() {
        assertReplacement("${PREFIX:}test", vars(), "test");
        assertReplacement("some ${varName:} text", vars(), "some  text");
        assertReplacement("some ${var1,var2:} text", vars(), "some  text");
        assertReplacement("some ${var1,var2:} text", vars("var2", "custom"), "some custom text");
    }

    @Test
    public void replaceVariablesShouldReplaceMultipleVariables() {
        assertReplacement("${v1}${v1}", vars("v1", "first", "v2", "second"), "firstfirst");
        assertReplacement("${v1}${v2}", vars("v1", "first", "v2", "second"), "firstsecond");
        assertReplacement("some${v1}text${v2}end", vars("v1", "first", "v2", "second"), "somefirsttextsecondend");
        assertReplacement("some ${v1} text ${v2} end", vars("v1", "first", "v2", "second"), "some first text second end");
        assertReplacement("some ${v1:other} text", vars("vx1", "replaced"), "some other text");
        assertReplacement("some ${v1,v2,v3:other} text ${v1,v2,v3:other}", vars("var10", "replaced", "v2", "s"), "some s text s");
        assertReplacement("some ${v1,v2:other}${v2,v3:other} text", vars("v1", "1", "v2", "2"), "some 12 text");
    }

    @Test
    @FixFor("debezium/dbz#2954")
    public void replaceVariablesShouldNotHangOnSelfReferencingOrCyclicVariables() {
        assertReplacement("${v1}", vars("v1", "${v1}"), "${v1}");
        assertReplacement("pre-${v1}-post", vars("v1", "${v1}"), "pre-${v1}-post");
        assertReplacement("${v1}${v2}", vars("v1", "${v2}", "v2", "${v1}"), "${v1}${v2}");
        assertReplacement("pwd=${password}", vars("password", "p${ass}word"), "pwd=p${ass}word");
        assertReplacement("${v1}${v2}", vars("v1", "${v1}", "v2", "value2"), "${v1}value2");
        assertReplacement("${v1}${v2}", vars("v1", "value1", "v2", "${v2}"), "value1${v2}");
        assertReplacement("${v1}", vars("v1", "${v1:fallback}"), "fallback");
        assertReplacement("${v1}", vars("v1", "${v2}", "v2", "${v1:fallback2}"), "fallback2");
    }

    @Test
    @FixFor("debezium/dbz#2954")
    public void replaceVariablesShouldRecursivelyExpandSubstitutedVariablesAndDefaults() {
        assertReplacement("${v1}", vars("v1", "${v2}", "v2", "x"), "x");
        assertReplacement("${v1:${v2}}", vars("v2", "2"), "2");
        assertReplacement("${v1:${v2}}", vars("v1", "foo", "v2", "bar"), "foo");
        assertReplacement("${a}", Map.of("a", "${b}", "b", "${c}", "c", "${d}", "d", "done"), "done");
        assertReplacement("${url:${protocol}://${host}:${port}}", Map.of("protocol", "http", "host", "localhost", "port", "8080"), "http://localhost:8080");
    }

    @Test
    public void isNullOrEmptyReturnsTrueForNull() {
        assertThat(Strings.isNullOrEmpty(null)).isTrue();
    }

    @Test
    public void isNullOrEmptyReturnsTrueForEmptyString() {
        assertThat(Strings.isNullOrEmpty("")).isTrue();
    }

    @Test
    public void isNullOrEmptyReturnsFalseForFalseForNonEmptyString() {
        assertThat(Strings.isNullOrEmpty("hello")).isFalse();
    }

    @Test
    public void isNullOrEmptyReturnsFalseForFalseForBlankString() {
        assertThat(Strings.isNullOrEmpty("     ")).isFalse();
    }

    @Test
    public void isNumericShouldReturnFalseForNull() {
        assertThat(Strings.isNumeric(null)).isFalse();
    }

    @Test
    public void isNumericShouldReturnFalseForEmptyString() {
        assertThat(Strings.isNumeric("")).isFalse();
    }

    @Test
    public void isNumericShouldReturnFalseForBlankString() {
        assertThat(Strings.isNumeric("     ")).isFalse();
    }

    @Test
    public void isNumericShouldReturnTrueForNumericString() {
        assertThat(Strings.isNumeric("123")).isTrue();
    }

    public void unquoteIdentifierPartShouldReturnNullForNull() {
        assertThat(Strings.unquoteIdentifierPart(null)).isNull();
    }

    @Test
    public void unquoteIdentifierPartShouldReturnSameValueForUnquotedString() {
        assertThat(Strings.unquoteIdentifierPart("table")).isEqualTo("table");
    }

    @Test
    public void unquoteIdentifierPartShouldReturnEmptyStringForEmptyQuotedString() {
        assertThat(Strings.unquoteIdentifierPart("''")).isEqualTo("");
    }

    @Test
    public void unquoteIdentifierPartShouldReturnUnquotedString() {
        assertThat(Strings.unquoteIdentifierPart("'Table'")).isEqualTo("Table");
    }

    @Test
    public void unquoteIdentifierPartShouldUnescapeEscapedQuote() {
        assertThat(Strings.unquoteIdentifierPart("'Tab''le'")).isEqualTo("Tab'le");
    }

    @Test
    public void unquoteIdentifierPartShouldSupportDoubleQuotes() {
        assertThat(Strings.unquoteIdentifierPart("\"Tab\"\"le\"")).isEqualTo("Tab\"le");
    }

    @Test
    public void unquoteIdentifierPartShouldSupportBackTicks() {
        assertThat(Strings.unquoteIdentifierPart("`Tab``le`")).isEqualTo("Tab`le");
    }

    @Test
    public void hexStringToByteArrayShouldReturnCorrectByteArray() {
        assertThat(Strings.hexStringToByteArray(null)).isNull();
        assertThat(Strings.hexStringToByteArray("00")).isEqualTo(new byte[]{ 0 });
        assertThat(Strings.hexStringToByteArray("010203")).isEqualTo(new byte[]{ 1, 2, 3 });
        assertThat(Strings.hexStringToByteArray("CAFEBABE")).isEqualTo(new byte[]{ -54, -2, -70, -66 });
    }

    @Test
    public void regexSplit() {
        assertRegexSet("a,b", "a", "b");
        assertRegexSet("a\\,b", "a,b");
        assertRegexSet("a,b,", "a", "b");
        assertRegexSet("a,b\\,", "a", "b,");
        assertRegexSet("a\\\\\\,b", "a\\\\,b");
        assertRegexSet(
                "DROP TEMPORARY TABLE IF EXISTS .+ /\\\\* generated by server \\\\*/,"
                        + "INSERT INTO mysql.rds_heartbeat2\\(.*\\,.*\\) values \\(.*\\,.*\\) ON DUPLICATE KEY UPDATE value = .*",
                "DROP TEMPORARY TABLE IF EXISTS .+ /\\\\* generated by server \\\\*/",
                "INSERT INTO mysql.rds_heartbeat2\\(.*,.*\\) values \\(.*,.*\\) ON DUPLICATE KEY UPDATE value = .*");
        assertRegexList("a,b", "a", "b");
        assertRegexList("a\\,b", "a,b");
        assertRegexList("a,b,", "a", "b");
        assertRegexList("a,b\\,", "a", "b,");
        assertRegexList("a\\\\\\,b", "a\\\\,b");
        assertRegexList("DROP TEMPORARY TABLE IF EXISTS .+ /\\\\* generated by server \\\\*/,"
                + "INSERT INTO mysql.rds_heartbeat2\\(.*\\,.*\\) values \\(.*\\,.*\\) ON DUPLICATE KEY UPDATE value = .*",
                "DROP TEMPORARY TABLE IF EXISTS .+ /\\\\* generated by server \\\\*/",
                "INSERT INTO mysql.rds_heartbeat2\\(.*,.*\\) values \\(.*,.*\\) ON DUPLICATE KEY UPDATE value = .*");
    }

    @Test
    public void joinShouldExcludeFirstNullableElement() {
        assertThat(Strings.join(",", Arrays.asList(null, "b", "c"))).isEqualTo("b,c");
    }

    @Test
    public void joinShouldExcludeSecondNullableElement() {
        assertThat(Strings.join(",", Arrays.asList("a", null, "c"))).isEqualTo("a,c");
    }

    @Test
    public void joinShouldExcludeAllNullableElements() {
        assertThat(Strings.join(",", Arrays.asList(null, null, null))).isEqualTo("");
    }

    @Test
    public void joinWithConversionShouldConvertAllElements() {
        assertThat(Strings.join(",", Arrays.asList("a", "b", "c"), s -> "_" + s)).isEqualTo("_a,_b,_c");
    }

    @Test
    void regexSplitWrongEscape() {
        assertThrows(ParsingException.class, () -> {
            Strings.setOfRegex("a,b\\,c\\");
        });
    }

    @Test
    @FixFor("DBZ-1164")
    public void asDurationShouldConvertValue() {
        assertThat(Strings.asDuration(null)).isNull();
        assertThat(Strings.asDuration("24:00:00")).isEqualTo(Duration.parse("PT24H"));
        assertThat(Strings.asDuration("18:02:54.123")).isEqualTo(Duration.parse("PT18H2M54.123S"));
        assertThat(Strings.asDuration("18:02:54.123456789")).isEqualTo(Duration.parse("PT18H2M54.123456789S"));
        assertThat(Strings.asDuration("24:00:01")).isEqualTo(Duration.parse("PT24H1S"));
    }

    @Test
    public void startsWithIgnoreCase() {
        assertThat(Strings.startsWithIgnoreCase("INSERT INTO", "insert")).isTrue();
        assertThat(Strings.startsWithIgnoreCase("INSERT INTO", "INSERT")).isTrue();
        assertThat(Strings.startsWithIgnoreCase("insert INTO", "INSERT")).isTrue();
        assertThat(Strings.startsWithIgnoreCase("INSERT INTO", "update")).isFalse();
    }

    @Test
    @FixFor("DBZ-1340")
    public void getBegin() {
        assertThat(Strings.getBegin(null, 10)).isNull();
        assertThat(Strings.getBegin("", 10)).isEqualTo("");
        assertThat(Strings.getBegin("INSERT ", 7)).isEqualTo("INSERT ");
        assertThat(Strings.getBegin("INSERT INTO", 7)).isEqualTo("INSERT ");
        assertThat(Strings.getBegin("UPDATE mytable", 7)).isEqualTo("UPDATE ");
        assertThat(Strings.getBegin("delete from ", 7).toUpperCase()).isEqualTo("DELETE ");
    }

    @Test
    public void isBlankShouldReturnTrueForNull() {
        assertThat(Strings.isNullOrBlank(null)).isTrue();
    }

    @Test
    public void isBlankShouldReturnTrueForEmptyString() {
        assertThat(Strings.isNullOrBlank("")).isTrue();
    }

    @Test
    public void isBlankShouldReturnTrueForStringWithOnlyWhitespace() {
        assertThat(Strings.isNullOrBlank("  \t ")).isTrue();
    }

    @Test
    public void isBlankShouldReturnFalseForStringWithNonWhitespaceCharacters() {
        assertThat(Strings.isNullOrBlank("not blank")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2749")
    public void durationToString() {
        assertThat(Strings.duration(0)).isEqualTo("00:00:00.0");
        assertThat(Strings.duration(1)).isEqualTo("00:00:00.001");
        assertThat(Strings.duration(10)).isEqualTo("00:00:00.01");
        assertThat(Strings.duration(100)).isEqualTo("00:00:00.1");
        assertThat(Strings.duration(1_000)).isEqualTo("00:00:01.0");
        assertThat(Strings.duration(60_000)).isEqualTo("00:01:00.0");
        assertThat(Strings.duration(61_010)).isEqualTo("00:01:01.01");
        assertThat(Strings.duration(3_600_000)).isEqualTo("01:00:00.0");
        assertThat(Strings.duration(36_000_000)).isEqualTo("10:00:00.0");
        assertThat(Strings.duration(540_000_000)).isEqualTo("150:00:00.0");
        assertThat(Strings.duration(-541_934_321)).isEqualTo("-150:32:14.321");
        assertThat(Strings.duration(541_934_321)).isEqualTo("150:32:14.321");
        assertThat(Strings.duration(Long.MAX_VALUE)).isEqualTo("2562047788015:12:55.807");
        assertThat(Strings.duration(Long.MIN_VALUE)).isEqualTo("-2562047788015:12:55.808");
    }

    protected void assertReplacement(String before, Map<String, String> replacements, String after) {
        String result = Strings.replaceVariables(before, replacements::get);
        assertThat(result).isEqualTo(after);
    }

    protected Map<String, String> vars() {
        return Map.of();
    }

    protected Map<String, String> vars(String var1, String val1) {
        return Collect.hashMapOf(var1, val1);
    }

    protected Map<String, String> vars(String var1, String val1, String var2, String val2) {
        return Collect.hashMapOf(var1, val1, var2, val2);
    }

    protected void assertRegexSet(String patterns, String... matches) {
        Set<Pattern> regexSet = Strings.setOfRegex(patterns);

        assertThat(regexSet.stream()
                .map(Pattern::pattern)
                .collect(Collectors.toSet())).containsOnly(matches);
    }

    protected void assertRegexList(String patterns, String... matches) {
        List<Pattern> regexList = Strings.listOfRegex(patterns, Pattern.CASE_INSENSITIVE);
        assertThat(regexList.stream()
                .map(Pattern::pattern)
                .collect(Collectors.toList())).isEqualTo(Arrays.asList((Object[]) matches));
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldReturnEmptyForNullInput() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase(null))
                .isEqualTo("");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldReturnEmptyForEmptyInput() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase(""))
                .isEqualTo("");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleNoSeparators() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("hello"))
                .isEqualTo("hello");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleUnderscores() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("hello_world"))
                .isEqualTo("helloWorld");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleDots() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("hello.world"))
                .isEqualTo("helloWorld");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleDotsAndUnderscores() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("hello.world_and_universe"))
                .isEqualTo("helloWorldAndUniverse");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldConvertUpperCaseInput() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("HELLO_WORLD"))
                .isEqualTo("helloWorld");
    }

    @Test
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleMultipleConsecutiveSeparators() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("hello__world..universe"))
                .isEqualTo("helloWorldUniverse");
    }

    @Test
    @FixFor("debezium/dbz#3200")
    public void convertDotAndUnderscoreStringToCamelCaseShouldKeepExistingCamelCase() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("firstName"))
                .isEqualTo("firstName");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("inventory.customerOrders"))
                .isEqualTo("inventoryCustomerOrders");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("order_lineItem"))
                .isEqualTo("orderLineItem");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("public.orderItems.unitPrice"))
                .isEqualTo("publicOrderItemsUnitPrice");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("FirstName"))
                .isEqualTo("firstName");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("order_ID"))
                .isEqualTo("orderId");
    }

    @Test
    @FixFor("debezium/dbz#3200")
    public void convertDotAndUnderscoreStringToCamelCaseShouldLowerCaseLeadingAcronym() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("URLPath"))
                .isEqualTo("urlPath");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("URL_path"))
                .isEqualTo("urlPath");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("customer_XMLData"))
                .isEqualTo("customerXMLData");
    }

    @Test
    @FixFor("debezium/dbz#3200")
    public void convertDotAndUnderscoreStringToCamelCaseShouldLowerCaseLeadingPluralAcronym() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("IDs"))
                .isEqualTo("ids");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("URLs"))
                .isEqualTo("urls");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("URLsList"))
                .isEqualTo("urlsList");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("IDs_count"))
                .isEqualTo("idsCount");
    }

    @Test
    @FixFor("debezium/dbz#3200")
    public void convertDotAndUnderscoreStringToLegacyCamelCaseShouldLowerCaseRestOfEachWord() {
        assertThat(Strings.convertDotAndUnderscoreStringToLegacyCamelCase("inventory.customerOrders"))
                .isEqualTo("inventoryCustomerorders");
        assertThat(Strings.convertDotAndUnderscoreStringToLegacyCamelCase("dbo.CustomerOrders"))
                .isEqualTo("dboCustomerorders");
        assertThat(Strings.convertDotAndUnderscoreStringToLegacyCamelCase("HELLO_WORLD"))
                .isEqualTo("helloWorld");
        assertThat(Strings.convertDotAndUnderscoreStringToLegacyCamelCase("_hello_world"))
                .isEqualTo("helloWorld");
        assertThat(Strings.convertDotAndUnderscoreStringToLegacyCamelCase("..."))
                .isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#2725")
    public void convertDotAndUnderscoreStringToCamelCaseShouldHandleLeadingAndTrailingSeparators() {
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("_hello_world"))
                .isEqualTo("helloWorld");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase(".foo.bar"))
                .isEqualTo("fooBar");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("__leading_and_trailing__"))
                .isEqualTo("leadingAndTrailing");
        assertThat(Strings.convertDotAndUnderscoreStringToCamelCase("..."))
                .isEqualTo("");
    }

    @Test
    public void listOfTrimmedWithCommaDelimiterShouldTrimWhitespace() {
        // Test with spaces after commas (like multiline YAML)
        List<String> result = Strings.listOfTrimmed("db1.col1, db2.col2 , db3.col3", Function.identity());
        assertThat(result).containsExactly("db1.col1", "db2.col2", "db3.col3");
    }

    @Test
    public void listOfTrimmedWithCommaDelimiterShouldHandleLeadingWhitespace() {
        List<String> result = Strings.listOfTrimmed(" db1, db2, db3", Function.identity());
        assertThat(result).containsExactly("db1", "db2", "db3");
    }

    @Test
    public void listOfTrimmedWithCommaDelimiterShouldHandleTrailingWhitespace() {
        List<String> result = Strings.listOfTrimmed("db1 , db2 , db3 ", Function.identity());
        assertThat(result).containsExactly("db1", "db2", "db3");
    }

    @Test
    public void listOfTrimmedWithCommaDelimiterShouldReturnEmptyListForNull() {
        List<String> result = Strings.listOfTrimmed((String) null, Function.identity());
        assertThat(result).isEmpty();
    }

    @Test
    public void listOfTrimmedWithCommaDelimiterShouldFilterNullResults() {
        List<String> result = Strings.listOfTrimmed("db1, , db3", s -> s.isEmpty() ? null : s);
        assertThat(result).containsExactly("db1", "db3");
    }

    @Test
    public void listOfTrimmedWithCustomDelimiterShouldTrimWhitespace() {
        List<String> result = Strings.listOfTrimmed("db1| db2 | db3", '|', Function.identity());
        assertThat(result).containsExactly("db1", "db2", "db3");
    }

    @Test
    @FixFor("debezium/dbz#2844")
    public void listOfTrimmedWithRegexSpecialCharactersAsDelimiter() {
        assertThat(Strings.listOfTrimmed("db1[ db2 [ db3", '[', Function.identity()))
                .containsExactly("db1", "db2", "db3");
        assertThat(Strings.listOfTrimmed("db1] db2 ] db3", ']', Function.identity()))
                .containsExactly("db1", "db2", "db3");
        assertThat(Strings.listOfTrimmed("db1\\ db2 \\ db3", '\\', Function.identity()))
                .containsExactly("db1", "db2", "db3");
        assertThat(Strings.listOfTrimmed("db1^ db2 ^ db3", '^', Function.identity()))
                .containsExactly("db1", "db2", "db3");
        assertThat(Strings.listOfTrimmed("db1. db2 . db3", '.', Function.identity()))
                .containsExactly("db1", "db2", "db3");
        assertThat(Strings.listOfTrimmed("db1- db2 - db3", '-', Function.identity()))
                .containsExactly("db1", "db2", "db3");
    }

    @Test
    @FixFor("debezium/dbz#2844")
    public void setOfWithRegexSpecialCharactersAsDelimiter() {
        assertThat(Strings.setOf("db1[ db2 [ db3", '[', Function.identity()))
                .containsExactlyInAnyOrder("db1", " db2 ", " db3");
        assertThat(Strings.setOf("db1] db2 ] db3", ']', Function.identity()))
                .containsExactlyInAnyOrder("db1", " db2 ", " db3");
        assertThat(Strings.setOf("db1\\ db2 \\ db3", '\\', Function.identity()))
                .containsExactlyInAnyOrder("db1", " db2 ", " db3");
        assertThat(Strings.setOf("db1^ db2 ^ db3", '^', Function.identity()))
                .containsExactlyInAnyOrder("db1", " db2 ", " db3");
    }

    @Test
    @FixFor("debezium/dbz#2844")
    public void setOfTrimmedWithRegexSpecialCharactersAsDelimiter() {
        assertThat(Strings.setOfTrimmed("db1[ db2 [ db3", '[', Function.identity()))
                .containsExactlyInAnyOrder("db1", "db2", "db3");
        assertThat(Strings.setOfTrimmed("db1] db2 ] db3", ']', Function.identity()))
                .containsExactlyInAnyOrder("db1", "db2", "db3");
        assertThat(Strings.setOfTrimmed("db1\\ db2 \\ db3", '\\', Function.identity()))
                .containsExactlyInAnyOrder("db1", "db2", "db3");
        assertThat(Strings.setOfTrimmed("db1^ db2 ^ db3", '^', Function.identity()))
                .containsExactlyInAnyOrder("db1", "db2", "db3");
    }

    @Test
    public void listOfTrimmedWithCustomSplitterShouldTrimWhitespace() {
        List<String> result = Strings.listOfTrimmed("db1.col1, db2.col2 , db3.col3",
                s -> s.split(","), Function.identity());
        assertThat(result).containsExactly("db1.col1", "db2.col2", "db3.col3");
    }

    @Test
    @FixFor("debezium/dbz#2719")
    public void shouldMaskSensitiveDataWithDefaultMask() {
        String result = Strings.mask("Server host=db.internal:3306 user=admin pass=secret", "***", "admin", "secret");
        assertThat(result).isEqualTo("Server host=db.internal:3306 user=*** pass=***");
    }

    @Test
    @FixFor("debezium/dbz#2719")
    public void shouldMaskSensitiveDataWithCustomMask() {
        String result = Strings.mask("Server host=db.internal:3306 user=admin pass=secret", "<REDACTED>", "admin", "secret");
        assertThat(result).isEqualTo("Server host=db.internal:3306 user=<REDACTED> pass=<REDACTED>");
    }

    @Test
    @FixFor("debezium/dbz#2719")
    public void shouldHandleNullAndEmptyInMask() {
        assertThat(Strings.mask(null, "***", "secret")).isNull();
        assertThat(Strings.mask("test", "***", (String[]) null)).isEqualTo("test");
        assertThat(Strings.mask("test", "***", (String) null)).isEqualTo("test");
        assertThat(Strings.mask("test", "***", "")).isEqualTo("test");
        assertThat(Strings.mask("test", null, "test")).isEqualTo("***");
    }

    @Test
    @FixFor("debezium/dbz#2953")
    public void asNumberShouldParseIntegralValuesFittingInPrimitives() {
        assertThat(Strings.asNumber("123")).isEqualTo((short) 123);
        assertThat(Strings.asNumber("-123")).isEqualTo((short) -123);
        assertThat(Strings.asNumber("100000")).isEqualTo(100000);
        assertThat(Strings.asNumber("-100000")).isEqualTo(-100000);
        assertThat(Strings.asNumber("10000000000")).isEqualTo(10000000000L);
        assertThat(Strings.asNumber(Long.toString(Long.MAX_VALUE))).isEqualTo(Long.MAX_VALUE);
        assertThat(Strings.asNumber(Long.toString(Long.MIN_VALUE))).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    @FixFor("debezium/dbz#2953")
    public void asNumberShouldParseLargeIntegersAsBigIntegerWithoutPrecisionLoss() {
        final BigInteger longMaxPlusOne = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE);
        final BigInteger longMinMinusOne = BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE);
        assertThat(Strings.asNumber(longMaxPlusOne.toString())).isEqualTo(longMaxPlusOne);
        assertThat(Strings.asNumber(longMinMinusOne.toString())).isEqualTo(longMinMinusOne);

        final BigInteger largeInt = new BigInteger("123456789012345678901234567890");
        assertThat(Strings.asNumber(largeInt.toString())).isEqualTo(largeInt);

        final BigInteger veryLargeInt = new BigInteger("1" + "0".repeat(50));
        assertThat(Strings.asNumber(veryLargeInt.toString())).isEqualTo(veryLargeInt);
    }

    @Test
    @FixFor("debezium/dbz#2953")
    public void asNumberShouldParseFloatingPointAndDecimalValues() {
        assertThat(Strings.asNumber("1.5")).isEqualTo(1.5f);
        assertThat(Strings.asNumber("0.1")).isEqualTo(0.1f);
        assertThat(Strings.asNumber("3.14")).isEqualTo(3.14f);
        assertThat(Strings.asNumber("3.141592653589793")).isEqualTo(3.141592653589793d);
        assertThat(Strings.asNumber("3.1415926535897932384626433832795")).isEqualTo(new BigDecimal("3.1415926535897932384626433832795"));
        assertThat(Strings.asNumber("1e-40")).isEqualTo(1e-40d);
        assertThat(Strings.asNumber("1e-50")).isEqualTo(1e-50d);
        assertThat(Strings.asNumber("1e-400")).isEqualTo(new BigDecimal("1e-400"));
        assertThat(Strings.asNumber("1e39")).isEqualTo(1e39d);
        assertThat(Strings.asNumber("1e400")).isEqualTo(new BigDecimal("1e400"));
        assertThat(Strings.asNumber("0.0")).isEqualTo(0.0f);
        assertThat(Strings.asNumber("-0.0")).isEqualTo(-0.0f);
        assertThat(Strings.asNumber("Infinity")).isEqualTo(Float.POSITIVE_INFINITY);
        assertThat(Strings.asNumber("-Infinity")).isEqualTo(Float.NEGATIVE_INFINITY);
        assertThat(Strings.asNumber("NaN")).isEqualTo(Float.NaN);
    }

    @Test
    @FixFor("debezium/dbz#2953")
    public void asNumberShouldAcceptSameFloatingPointSyntaxAsFloatValueOf() {
        assertThat(Strings.asNumber(" 0.0")).isEqualTo(0.0f);
        assertThat(Strings.asNumber("0.0f")).isEqualTo(0.0f);
        assertThat(Strings.asNumber("1.5d")).isEqualTo(1.5f);
        assertThat(Strings.asNumber("0x0p0")).isEqualTo(0.0f);
        assertThat(Strings.asNumber(" Infinity")).isEqualTo(Float.POSITIVE_INFINITY);
        assertThat(Strings.asNumber("+Infinity")).isEqualTo(Float.POSITIVE_INFINITY);
        assertThat(Strings.asNumber("1e400d")).isEqualTo(new BigDecimal("1e400"));
        assertThat(Strings.asNumber("1e-400f")).isEqualTo(new BigDecimal("1e-400"));
    }

    @Test
    @FixFor("debezium/dbz#2953")
    public void asNumberShouldHandleNullAndInvalidValuesWithDefault() {
        assertThat(Strings.asNumber(null)).isNull();
        assertThat(Strings.asNumber("")).isNull();
        assertThat(Strings.asNumber("not-a-number")).isNull();
        assertThat(Strings.asNumber(null, () -> 42)).isEqualTo(42);
        assertThat(Strings.asNumber("invalid", () -> 42)).isEqualTo(42);
    }

    @Test
    @FixFor("debezium/dbz#3194")
    public void toSnakeCaseShouldSeparateSingleDigitBetweenLetters() {
        assertThat(Strings.toSnakeCase("line1Address")).isEqualTo("line_1_address");
        assertThat(Strings.toSnakeCase("v1b")).isEqualTo("v_1_b");
        assertThat(Strings.toSnakeCase("1aB")).isEqualTo("1_a_b");
        assertThat(Strings.toSnakeCase("aB1")).isEqualTo("a_b_1");
        assertThat(Strings.toSnakeCase("sha256Hash")).isEqualTo("sha_256_hash");
        assertThat(Strings.toSnakeCase("dotted.name")).isEqualTo("dotted_name");
        assertThat(Strings.toSnakeCase("CamelCaseName")).isEqualTo("camel_case_name");
        assertThat(Strings.toSnakeCase(null)).isNull();
    }
}
