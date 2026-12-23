/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;
import io.debezium.connector.oracle.logminer.parser.SelectLobParser;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * Unit tests for the Oracle LogMiner {@code SEL_LOB_LOCATOR} operation parser, {@link SelectLobParser}.
 *
 * @author Chris Cranford
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER)
public class SelectLobParserTest {

    private static SelectLobParser parser = new SelectLobParser();

    @Test
    @FixFor("DBZ-2948")
    public void shouldParseSimpleClobBasedLobSelect() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.CLOB_TEST"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_DATA").create())
                .addColumn(Column.editor().name("VAL_CLOB").create())
                .create();

        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6174); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6174); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6174); \n" +
                "BEGIN\n" +
                " select \"VAL_CLOB\" into loc_c from \"DEBEZIUM\".\"CLOB_TEST\" where \"ID\" = '2' and \"VAL_DATA\" = 'Test2' for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isFalse();
        assertThat(parser.getColumnName()).isEqualTo("VAL_CLOB");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("CLOB_TEST");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(3);
        assertThat(entry.getOldValues()[0]).isEqualTo("2");
        assertThat(entry.getOldValues()[1]).isEqualTo("Test2");
        assertThat(entry.getNewValues()).hasSize(3);
        assertThat(entry.getNewValues()[0]).isEqualTo("2");
        assertThat(entry.getNewValues()[1]).isEqualTo("Test2");
    }

    @Test
    @FixFor("DBZ-2948")
    public void shouldParseSimpleBlobBasedLobSelect() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.BLOB_TEST"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_DATA").create())
                .addColumn(Column.editor().name("VAL_BLOB").create())
                .create();

        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6174); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6174); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6174); \n" +
                "BEGIN\n" +
                " select \"VAL_BLOB\" into loc_b from \"DEBEZIUM\".\"BLOB_TEST\" where \"ID\" = '2' and \"VAL_DATA\" = 'Test2' for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isTrue();
        assertThat(parser.getColumnName()).isEqualTo("VAL_BLOB");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("BLOB_TEST");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(3);
        assertThat(entry.getOldValues()[0]).isEqualTo("2");
        assertThat(entry.getOldValues()[1]).isEqualTo("Test2");
        assertThat(entry.getNewValues()).hasSize(3);
        assertThat(entry.getNewValues()[0]).isEqualTo("2");
        assertThat(entry.getNewValues()[1]).isEqualTo("Test2");
    }

    @Test
    @FixFor("debezium/dbz#3109")
    public void shouldParseJsonBasedLobSelect() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.JSON_TEST"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_DATA").create())
                .addColumn(Column.editor().name("VAL_JSON").create())
                .create();

        // LogMiner marks the locator of a JSON column with a hint
        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6156); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6156); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6156); \n" +
                "BEGIN\n" +
                " select \"VAL_JSON\" into loc_b /* JSON */ from \"DEBEZIUM\".\"JSON_TEST\" where \"ID\" = '2' and \"VAL_DATA\" = 'Test2' for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isTrue();
        assertThat(parser.getColumnName()).isEqualTo("VAL_JSON");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("JSON_TEST");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(3);
        assertThat(entry.getOldValues()[0]).isEqualTo("2");
        assertThat(entry.getOldValues()[1]).isEqualTo("Test2");
        assertThat(entry.getNewValues()).hasSize(3);
        assertThat(entry.getNewValues()[0]).isEqualTo("2");
        assertThat(entry.getNewValues()[1]).isEqualTo("Test2");
    }

    @Test
    @FixFor("DBZ-2948")
    public void shouldParseComplexClobBasedLobSelect() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.BIG_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("NAME").create())
                .addColumn(Column.editor().name("AGE").create())
                .addColumn(Column.editor().name("ADRESS").create())
                .addColumn(Column.editor().name("TD").create())
                .addColumn(Column.editor().name("FLAG").create())
                .addColumn(Column.editor().name("CLOB_COL").create())
                .create();

        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6426); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6426); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6426); \n" +
                "BEGIN\n" +
                " select \"CLOB_COL\" into loc_c from \"DEBEZIUM\".\"BIG_TABLE\" where \"ID\" = '651900002' and \"NAME\" = " +
                "'person number 651900002' and \"AGE\" = '125' and \"ADRESS\" = 'street:651900002 av: 651900002 house: 651900002'" +
                " and \"TD\" = TO_DATE('15-MAY-21', 'DD-MON-RR') and \"FLAG\" IS NULL for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isFalse();
        assertThat(parser.getColumnName()).isEqualTo("CLOB_COL");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("BIG_TABLE");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(7);
        assertThat(entry.getOldValues()[0]).isEqualTo("651900002");
        assertThat(entry.getOldValues()[1]).isEqualTo("person number 651900002");
        assertThat(entry.getOldValues()[2]).isEqualTo("125");
        assertThat(entry.getOldValues()[3]).isEqualTo("street:651900002 av: 651900002 house: 651900002");
        assertThat(entry.getOldValues()[4]).isEqualTo("TO_DATE('15-MAY-21', 'DD-MON-RR')");
        assertThat(entry.getOldValues()[5]).isNull();
        assertThat(entry.getOldValues()).hasSize(7);
        assertThat(entry.getNewValues()[0]).isEqualTo("651900002");
        assertThat(entry.getNewValues()[1]).isEqualTo("person number 651900002");
        assertThat(entry.getNewValues()[2]).isEqualTo("125");
        assertThat(entry.getNewValues()[3]).isEqualTo("street:651900002 av: 651900002 house: 651900002");
        assertThat(entry.getNewValues()[4]).isEqualTo("TO_DATE('15-MAY-21', 'DD-MON-RR')");
        assertThat(entry.getNewValues()[5]).isNull();
    }

    @Test
    @FixFor("DBZ-2948")
    public void shouldParseComplexBlobBasedLobSelect() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.BIG_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("NAME").create())
                .addColumn(Column.editor().name("AGE").create())
                .addColumn(Column.editor().name("ADRESS").create())
                .addColumn(Column.editor().name("TD").create())
                .addColumn(Column.editor().name("FLAG").create())
                .addColumn(Column.editor().name("BLOB_COL").create())
                .create();

        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6426); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6426); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6426); \n" +
                "BEGIN\n" +
                " select \"BLOB_COL\" into loc_b from \"DEBEZIUM\".\"BIG_TABLE\" where \"ID\" = '651900002' and \"NAME\" = " +
                "'person number 651900002' and \"AGE\" = '125' and \"ADRESS\" = 'street:651900002 av: 651900002 house: 651900002'" +
                " and \"TD\" = TO_DATE('15-MAY-21', 'DD-MON-RR') and \"FLAG\" IS NULL for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isTrue();
        assertThat(parser.getColumnName()).isEqualTo("BLOB_COL");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("BIG_TABLE");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(7);
        assertThat(entry.getOldValues()[0]).isEqualTo("651900002");
        assertThat(entry.getOldValues()[1]).isEqualTo("person number 651900002");
        assertThat(entry.getOldValues()[2]).isEqualTo("125");
        assertThat(entry.getOldValues()[3]).isEqualTo("street:651900002 av: 651900002 house: 651900002");
        assertThat(entry.getOldValues()[4]).isEqualTo("TO_DATE('15-MAY-21', 'DD-MON-RR')");
        assertThat(entry.getOldValues()[5]).isNull();
        assertThat(entry.getOldValues()).hasSize(7);
        assertThat(entry.getNewValues()[0]).isEqualTo("651900002");
        assertThat(entry.getNewValues()[1]).isEqualTo("person number 651900002");
        assertThat(entry.getNewValues()[2]).isEqualTo("125");
        assertThat(entry.getNewValues()[3]).isEqualTo("street:651900002 av: 651900002 house: 651900002");
        assertThat(entry.getNewValues()[4]).isEqualTo("TO_DATE('15-MAY-21', 'DD-MON-RR')");
        assertThat(entry.getNewValues()[5]).isNull();
    }

    @Test
    @FixFor("DBZ-4994")
    public void shouldParseColumnWithEscapedSingleQuoteColumnValues() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.QUOTE_TABLE"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("NAME").create())
                .addColumn(Column.editor().name("CLOB_COL").create())
                .create();

        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6426); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6426); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6426); \n" +
                "BEGIN\n" +
                " select \"CLOB_COL\" into loc_c from \"DEBEZIUM\".\"QUOTE_TABLE\" where \"ID\" = '1' and \"NAME\" = " +
                "'2\"''\" sd f\"\"\" '''''''' ''''' for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(parser.isBinary()).isFalse();
        assertThat(parser.getColumnName()).isEqualTo("CLOB_COL");

        assertThat(entry.getObjectOwner()).isEqualTo("DEBEZIUM");
        assertThat(entry.getObjectName()).isEqualTo("QUOTE_TABLE");
        assertThat(entry.getEventType()).isEqualTo(EventType.SELECT_LOB_LOCATOR);
        assertThat(entry.getOldValues()).hasSize(3);
        assertThat(entry.getOldValues()[0]).isEqualTo("1");
        assertThat(entry.getOldValues()[1]).isEqualTo("2\"'\" sd f\"\"\" '''' ''");
        assertThat(entry.getOldValues()[2]).isNull();
        assertThat(entry.getNewValues()).hasSize(3);
        assertThat(entry.getNewValues()[0]).isEqualTo("1");
        assertThat(entry.getNewValues()[1]).isEqualTo("2\"'\" sd f\"\"\" '''' ''");
        assertThat(entry.getNewValues()[2]).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2672")
    public void shouldResetInheritedStateBetweenParses() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.CLOB_TEST"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_CLOB").create())
                .create();

        final String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                "BEGIN\n" +
                " select \"VAL_CLOB\" into loc_c from \"DEBEZIUM\".\"CLOB_TEST\" where \"ID\" = '2' for update;";

        parser.parse(redoSql, table);
        assertThat(parser.getColumnName()).isEqualTo("VAL_CLOB");
        assertThat(parser.getSchemaName()).isEqualTo("DEBEZIUM");
        assertThat(parser.getTableName()).isEqualTo("CLOB_TEST");

        final LogMinerDmlEntry entry = parser.parse(null, table);

        assertThat(parser.getColumnName()).isNull();
        assertThat(parser.getSchemaName()).isNull();
        assertThat(parser.getTableName()).isNull();
        assertThat(entry.getObjectOwner()).isNull();
        assertThat(entry.getObjectName()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3347")
    public void shouldUnescapeAdjacentQuotesInLobSelectWhereClause() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.CLOB_QUOTES"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_DATA").create())
                .addColumn(Column.editor().name("VAL_CLOB").create())
                .create();

        // LogMiner escapes every apostrophe of the VARCHAR2 value in the where-clause
        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6174); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6174); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6174); \n" +
                "BEGIN\n" +
                " select \"VAL_CLOB\" into loc_c from \"DEBEZIUM\".\"CLOB_QUOTES\" where \"ID\" = '2' and \"VAL_DATA\" = 'a''b'''' c''' for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(entry.getOldValues()[1]).isEqualTo("a'b'' c'");
        assertThat(entry.getNewValues()[1]).isEqualTo("a'b'' c'");
    }

    @Test
    @FixFor("debezium/dbz#3347")
    public void shouldUnescapeApostrophesOfCapturedLobSelectWhereValues() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.LOB_QUOTES"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("V").create())
                .addColumn(Column.editor().name("C").create())
                .addColumn(Column.editor().name("O").create())
                .create();

        // SQL_REDO captured from Oracle 26ai LogMiner: a change of the CLOB C without an UPDATE of its row, so the values
        // of the other columns come only from the where-clause. The stored value of V is a'b.
        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6162); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6162); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6162); \n" +
                "BEGIN\n" +
                " select \"C\" into loc_c from \"DEBEZIUM\".\"LOB_QUOTES\" where \"ID\" = '21' and \"V\" = 'a''b' and \"O\" = '0' for update;\n";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(entry.getOldValues()[0]).isEqualTo("21");
        assertThat(entry.getOldValues()[1]).isEqualTo("a'b");
        assertThat(entry.getNewValues()[1]).isEqualTo("a'b");
        assertThat(entry.getOldValues()[3]).isEqualTo("0");

        // The stored value of V is a'b', so the literal ends with an escaped apostrophe followed by the closing one
        redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6168); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6168); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6168); \n" +
                "BEGIN\n" +
                " select \"C\" into loc_c from \"DEBEZIUM\".\"LOB_QUOTES\" where \"ID\" = '24' and \"V\" = 'a''b''' and \"O\" = '0' for update;\n";

        entry = parser.parse(redoSql, table);

        assertThat(entry.getOldValues()[0]).isEqualTo("24");
        assertThat(entry.getOldValues()[1]).isEqualTo("a'b'");
        assertThat(entry.getNewValues()[1]).isEqualTo("a'b'");
        assertThat(entry.getOldValues()[3]).isEqualTo("0");
    }

    @Test
    @FixFor("debezium/dbz#3348")
    public void shouldKeepQuotedNullTextInLobSelectWhereClause() throws Exception {
        final Table table = Table.editor()
                .tableId(TableId.parse("DEBEZIUM.CLOB_NULL_TEXT"))
                .addColumn(Column.editor().name("ID").create())
                .addColumn(Column.editor().name("VAL_DATA").create())
                .addColumn(Column.editor().name("VAL_DATA2").create())
                .addColumn(Column.editor().name("VAL_DATA3").create())
                .addColumn(Column.editor().name("VAL_CLOB").create())
                .create();

        // The values of the first two columns are the texts NULL and null, the third one is a SQL null
        String redoSql = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6174); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6174); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6174); \n" +
                "BEGIN\n" +
                " select \"VAL_CLOB\" into loc_c from \"DEBEZIUM\".\"CLOB_NULL_TEXT\" where \"ID\" = '3' and \"VAL_DATA\" = 'NULL'" +
                " and \"VAL_DATA2\" = 'null' and \"VAL_DATA3\" IS NULL for update;";

        LogMinerDmlEntry entry = parser.parse(redoSql, table);

        assertThat(entry.getOldValues()[1]).isEqualTo("NULL");
        assertThat(entry.getOldValues()[2]).isEqualTo("null");
        assertThat(entry.getOldValues()[3]).isNull();
        assertThat(entry.getNewValues()[1]).isEqualTo("NULL");
        assertThat(entry.getNewValues()[2]).isEqualTo("null");
        assertThat(entry.getNewValues()[3]).isNull();
        assertThat(entry.getOldValues()[4]).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3348")
    public void shouldKeepQuotedNullTextInLobSelectWhereClauseCapturedFromLogMiner() throws Exception {
        final Table table = Table.editor()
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

        // SQL_REDO captured from an Oracle 26ai LogMiner session, where a LOB was changed without an UPDATE of its row
        final String preamble = "DECLARE \n" +
                " loc_c CLOB; \n" +
                " buf_c VARCHAR2(6210); \n" +
                " loc_b BLOB; \n" +
                " buf_b RAW(6210); \n" +
                " loc_nc NCLOB; \n" +
                " buf_nc NVARCHAR2(6210); \n" +
                "BEGIN\n";

        // V and CH hold the text NULL
        LogMinerDmlEntry entry = parser.parse(preamble +
                " select \"B\" into loc_b from \"DEBEZIUM\".\"LOB_NULL_TEXT\" where \"ID\" = '6' and \"V\" = 'NULL'" +
                " and \"CH\" = 'NULL      ' and \"N\" = '6.25' and \"D\" = TO_DATE('07-DEC-26', 'DD-MON-RR')" +
                " and \"TS\" = TO_TIMESTAMP('07-DEC-26 10.11.12.123456 AM') and \"O\" = 'o6' for update;", table);
        for (Object[] values : new Object[][]{ entry.getOldValues(), entry.getNewValues() }) {
            assertThat(values[1]).isEqualTo("NULL");
            assertThat(values[2]).isEqualTo("NULL      ");
            assertThat(values[8]).isEqualTo("o6");
        }

        // V holds the text null
        entry = parser.parse(preamble +
                " select \"C\" into loc_c from \"DEBEZIUM\".\"LOB_NULL_TEXT\" where \"ID\" = '7' and \"V\" = 'null'" +
                " and \"CH\" = 'c''7       ' and \"N\" = '7.25' and \"D\" = TO_DATE('08-DEC-26', 'DD-MON-RR')" +
                " and \"TS\" = TO_TIMESTAMP('08-DEC-26 10.11.12.123456 AM') and \"O\" = 'o7' for update;", table);
        for (Object[] values : new Object[][]{ entry.getOldValues(), entry.getNewValues() }) {
            assertThat(values[1]).isEqualTo("null");
        }

        // O, the last column of the where-clause, holds the text NULL
        entry = parser.parse(preamble +
                " select \"C\" into loc_c from \"DEBEZIUM\".\"LOB_NULL_TEXT\" where \"ID\" = '10' and \"V\" = 'v10'" +
                " and \"CH\" = 'c''10      ' and \"N\" = '10.25' and \"D\" = TO_DATE('11-DEC-26', 'DD-MON-RR')" +
                " and \"TS\" = TO_TIMESTAMP('11-DEC-26 10.11.12.123456 AM') and \"O\" = 'NULL' for update;", table);
        for (Object[] values : new Object[][]{ entry.getOldValues(), entry.getNewValues() }) {
            assertThat(values[1]).isEqualTo("v10");
            assertThat(values[8]).isEqualTo("NULL");
        }
    }
}
