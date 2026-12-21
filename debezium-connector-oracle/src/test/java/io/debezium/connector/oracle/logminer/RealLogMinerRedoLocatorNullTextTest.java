/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;
import io.debezium.connector.oracle.logminer.parser.SelectLobParser;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * Feeds SEL_LOB_LOCATOR text captured from a real Oracle 26ai LogMiner session (V$LOGMNR_CONTENTS, rows copied byte for
 * byte into src/test/resources/logminer-real-redo) to the parser. The statements are the first of their group: a LOB
 * is changed without an UPDATE of its row, so the values of the other columns come from the where-clause.
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER)
public class RealLogMinerRedoLocatorNullTextTest {

    private static final Pattern RECORD = Pattern.compile("@@ ([^\\n]*)\\n<<<(.*?)>>>\\n", Pattern.DOTALL);

    private static List<String> redo(String file) throws IOException {
        final String text;
        try (InputStream in = RealLogMinerRedoLocatorNullTextTest.class.getResourceAsStream("/logminer-real-redo/" + file)) {
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        final List<String> result = new ArrayList<>();
        final Matcher m = RECORD.matcher(text);
        while (m.find()) {
            result.add(m.group(2));
        }
        return result;
    }

    private static Table table() {
        return Table.editor()
                .tableId(TableId.parse("DEBEZIUM.LOB_NULL_TEXT"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("V").create())
                .addColumn(Column.editor().name("CH").create())
                .addColumn(Column.editor().name("N").create())
                .addColumn(Column.editor().name("D").create())
                .addColumn(Column.editor().name("TS").create())
                .addColumn(Column.editor().name("C").create())
                .addColumn(Column.editor().name("B").create())
                .addColumn(Column.editor().name("O").create())
                .create();
    }

    @Test
    @FixFor("debezium/dbz#3348")
    public void shouldKeepNullTextOfRealSelectLobLocatorWhereValues() throws Exception {
        final List<String> rows = redo("SEL_LOB_LOCATOR_NULL_TEXT.txt");
        assertThat(rows).hasSize(6);
        int checked = 0;
        for (String sql : rows) {
            final LogMinerDmlEntry entry = new SelectLobParser().parse(sql, table());
            final String id = String.valueOf(entry.getOldValues()[0]);
            for (Object[] values : new Object[][]{ entry.getOldValues(), entry.getNewValues() }) {
                switch (id) {
                    case "6" -> {
                        assertThat(values[1]).isEqualTo("NULL");
                        assertThat(values[2]).isEqualTo("NULL      ");
                        assertThat(values[8]).isEqualTo("o6");
                    }
                    case "7" -> assertThat(values[1]).isEqualTo("null");
                    case "10" -> {
                        assertThat(values[1]).isEqualTo("v10");
                        assertThat(values[8]).isEqualTo("NULL");
                    }
                    default -> throw new AssertionError("unexpected row " + id);
                }
            }
            checked++;
        }
        assertThat(checked).isEqualTo(6);
    }
}
