/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Loggings;

import ch.qos.logback.classic.Level;
import oracle.jdbc.OracleTypes;

public abstract class AbstractPartialRollbackFilterTest {
    protected static final TableId TABLE = TableId.parse("db.schema.table");
    protected static final TableId OTHER_TABLE = TableId.parse("db.schema.other");
    protected static final Instant CHANGE_TIME = Instant.now();

    private CacheProvider cacheProvider;

    @BeforeEach
    void beforeEach() {
        cacheProvider = getCacheProvider();
    }

    @AfterEach
    void afterEach() throws Exception {
        if (cacheProvider != null) {
            cacheProvider.close();
            cacheProvider = null;
        }
    }

    // INSERT

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertScalar() throws Exception {
        // CREATE TABLE DBZ1960_01(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR(50));
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_01 (ID, STR0) VALUES (1, 'STR0-1-0');
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "2"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "2"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertEmpty() throws Exception {
        // CREATE TABLE DBZ1960_02(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_02 (ID, LOB0) VALUES (1, EMPTY_CLOB());
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertInline() throws Exception {
        // CREATE TABLE DBZ1960_03(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_03 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_04(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, LOB0 CLOB, EXT0 VARCHAR2(8000));
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_04 (ID, XML0, LOB0, EXT0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('LOB0-1-', 1985, '0'), RPAD('EXT0-1-', 4000, '0'));
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null), // SEQUENCE#=1
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_05(ID NUMERIC(9,0) PRIMARY KEY, EXT0 VARCHAR2(8000), XML0 XMLTYPE, LOB0 CLOB, LOB1 CLOB);
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_05 (ID, EXT0, XML0, LOB0, LOB1) VALUES (1, RPAD('EXT0-1-', 4000, '0'), XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('LOB0-1-', 1985, '0'), 'LOB1-1-0');
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    // UPDATE

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateScalar() throws Exception {
        // CREATE TABLE DBZ1960_06(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR(50));
        // INSERT INTO DBZ1960_06 (ID, STR0) VALUES (1, 'STR0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_06 SET STR0 = 'STR0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateEmpty() throws Exception {
        // CREATE TABLE DBZ1960_07(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_07 (ID, LOB0) VALUES (1, NULL);
        // SAVEPOINT s1;
        // UPDATE DBZ1960_07 SET LOB0 = EMPTY_CLOB() WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateInline() throws Exception {
        // CREATE TABLE DBZ1960_08(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_08 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_08 SET LOB0 = 'LOB0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_09(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, LOB0 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_09 (ID, XML0, LOB0, EXT0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'LOB0-1-0', 'EXT0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_09 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), LOB0 = RPAD('LOB0-1-', 1985, '1'), EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "8", null), // SEQUENCE#=1
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                // With lob.enabled=false, the following event will be removed as it will be the closest event to the rollback event,
                // since no events from the rolled-back statement are present. This case requires lob.enabled=true to work correctly.
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateXml() throws Exception {
        // CREATE TABLE DBZ1960_10(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE);
        // INSERT INTO DBZ1960_10 (ID, XML0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'));
        // SAVEPOINT s1;
        // UPDATE DBZ1960_10 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateScalarAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_11(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), XML0 XMLTYPE, LOB0 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_11 (ID, STR0, EXT0, LOB0) VALUES (1, 'STR0-1-0', 'EXT0-1-0', 'LOB0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_11 SET STR0 = 'STR0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), EXT0 = RPAD('EXT0-1-', 4000, '1'), LOB0 = RPAD('LOB0-1-', 1985, '1') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "7", null), // SEQUENCE#=1
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateScalarAndXml() throws Exception {
        // CREATE TABLE DBZ1960_12(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), XML0 XMLTYPE);
        // INSERT INTO DBZ1960_12 (ID, STR0, XML0) VALUES (1, 'STR0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'));
        // SAVEPOINT s1;
        // UPDATE DBZ1960_12 SET STR0 = 'STR0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "6", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_13(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_13 (ID, LOB0, XML0, EXT0, LOB1) VALUES (1, 'LOB0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'EXT0-1-0', 'LOB1-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_13 SET LOB0 = RPAD('LOB0-1-', 1985, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), EXT0 = RPAD('EXT0-1-', 4000, '1'), LOB1 = 'LOB1-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateScalarAndInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_14(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_14 (ID, STR0, LOB0, EXT0, LOB1) VALUES (1, 'STR0-1-0', 'LOB0-1-0', 'EXT0-1-0', 'LOB1-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_14 SET STR0 = 'STR0-1-1', EXT0 = RPAD('EXT0-1-', 4000, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), LOB0 = RPAD('LOB0-1-', 1985, '1'), LOB1 = 'LOB1-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "7"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackLobWrite() throws Exception {
        // CREATE TABLE DBZ1960_15(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_15 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ1960_15 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackLobTrim() throws Exception {
        // CREATE TABLE DBZ1960_16(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_16 (ID, LOB0) VALUES (1, 'LOB0-1-00');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ1960_16 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.TRIM(loc, 8);
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                // event(EventType.LOB_TRIM, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    // DELETE

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackDelete() throws Exception {
        // CREATE TABLE DBZ1960_17(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE, LOB1 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_17 (ID, STR0, LOB0, XML0, EXT0, LOB1) VALUES (1, 'STR0-1-0', RPAD('LOB0-1-', 1985, '0'), XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), RPAD('EXT0-1-', 4000, '0'), 'LOB1-1-0');
        // SAVEPOINT s1;
        // DELETE FROM DBZ1960_17 WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "6"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    // Rollback multiple operations

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbacks() throws Exception {
        // CREATE TABLE DBZ1960_18(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50));
        // INSERT INTO DBZ1960_18 (ID, STR0) VALUES (1, 'STR0-1-0');
        // INSERT INTO DBZ1960_18 (ID, STR0) VALUES (2, 'STR0-2-0');
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_18 (ID, STR0) VALUES (3, 'STR0-3-0');
        // UPDATE DBZ1960_18 SET STR0 = 'STR0-2-1' WHERE ID = 2;
        // DELETE FROM DBZ1960_18 WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "3"),
                event(EventType.UPDATE, 0, "CCCCCCCCCCCCCCCCCC", "4"),
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "6"),
                event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "7"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "6"),
                event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "7"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbacksAreScopedToTheirOwnTransaction() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        Transaction first = transaction("1");
        Transaction second = transaction("2");

        // Two concurrent transactions on the same table with interleaved redo. Each undo must only walk the
        // events of its own transaction; a walk across both would hit the other transaction's row first.
        addEvent(cache, first, event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        addEvent(cache, second, event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"));
        addEvent(cache, first, event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"));
        addEvent(cache, second, event(EventType.UPDATE, 0, "CCCCCCCCCCCCCCCCCC", "4"));
        addEvent(cache, second, event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "5"));
        addEvent(cache, first, event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"));
        addEvent(cache, first, event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "7"));

        // The first transaction rolled back to a savepoint taken before its insert
        assertThat(events(cache, first)).isEqualTo(new LogMinerEvent[]{
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "7"), });
        // The second transaction rolled back to a savepoint taken after its insert
        assertThat(events(cache, second)).isEqualTo(new LogMinerEvent[]{
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "5"), });
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void testRollbackMultiRowInserts() throws Exception {
        // CREATE TABLE MULTIROW(ID NUMERIC(18,0) PRIMARY KEY, COL0 VARCHAR2(20));
        // INSERT INTO MULTIROW VALUES (1, 'keep');
        // SAVEPOINT s1;
        // INSERT INTO MULTIROW VALUES (2, 'single');
        // INSERT INTO MULTIROW SELECT 10 + LEVEL, 'first' FROM DUAL CONNECT BY LEVEL <= 2;
        // INSERT INTO MULTIROW SELECT 20 + LEVEL, 'second' FROM DUAL CONNECT BY LEVEL <= 2;
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO MULTIROW VALUES (3, 'keep');
        // Version: 19c Enterprise Edition Release 19.3.0.0.0
        // The rows of a multi-row insert share an RS_ID, and so do the rows of its undo, which come in the order
        // the rows were inserted; the statements themselves are undone newest first
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "3"),
                event(EventType.INSERT, 0, "EEEEEEEEEEEEEEEEEE", "3"),
                event(EventType.INSERT, 0, "FFFFFFFFFFFFFFFFFF", "4"),
                event(EventType.INSERT, 0, "GGGGGGGGGGGGGGGGGG", "4"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "5"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "5"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "6"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "6"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "7"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "5"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "5"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "6"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "6"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "7"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRollbackLargeMultiRowInsert() throws Exception {
        // INSERT INTO MULTIROW VALUES (1, 'keep');
        // SAVEPOINT s1;
        // INSERT INTO MULTIROW SELECT 1 + LEVEL, 'rolled back' FROM DUAL CONNECT BY LEVEL <= 20000;
        // ROLLBACK TO SAVEPOINT s1;
        // Each rollback row after the first reverts the next row of the statement without a walk back over the
        // rollback rows before it and the rows still left
        final int rows = 20_000;
        final String[] rowIds = rowIds(rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        final List<LogMinerEvent> expected = new ArrayList<>();
        events.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        expected.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        for (String rowId : rowIds) {
            events.add(event(EventType.INSERT, 0, rowId, "2"));
        }
        for (String rowId : rowIds) {
            events.add(event(EventType.DELETE, 1, rowId, "3"));
            expected.add(event(EventType.DELETE, 1, rowId, "3"));
        }
        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }
        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        // Only the first rollback row walks back to the statement
        assertThat(filter.walks()).isEqualTo(1);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackLargeNumberOfInserts() throws Exception {
        // INSERT INTO T VALUES (0, 'keep');
        // SAVEPOINT s1;
        // INSERT INTO T VALUES (1, 'rolled back');
        // ... 20000 single-row statements
        // ROLLBACK TO SAVEPOINT s1;
        // The rollback rows revert the rows in reverse order, and each steps back over the run of rollback rows
        // before it at once rather than over each of them
        final int rows = 20_000;
        final String[] rowIds = rowIds(rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        final List<LogMinerEvent> expected = new ArrayList<>();
        events.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        expected.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.INSERT, 0, rowIds[i], "i" + i));
        }
        for (int i = rows - 1; i >= 0; i--) {
            events.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
            expected.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
        }

        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        // Each walk looks at the run before its rollback row and at the row it reverts
        assertThat(filter.walks()).isEqualTo(rows);
        assertThat(filter.steps()).isLessThanOrEqualTo(2 * rows);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackLargeNumberOfInsertsBetweenRolledBackInserts() throws Exception {
        // INSERT INTO T VALUES (0, 'keep');
        // SAVEPOINT s1; INSERT INTO T VALUES (1, 'rolled back'); ... SAVEPOINT s10000; INSERT INTO T VALUES (10000, 'rolled back');
        // INSERT INTO T VALUES (-10000, 'rolled back'); ROLLBACK TO SAVEPOINT s10000;
        // ...
        // INSERT INTO T VALUES (-1, 'rolled back'); ROLLBACK TO SAVEPOINT s1;
        // Each rollback starts a run of rollback rows of its own, which becomes one run with the rollback rows before
        // it once the insert between them is undone
        final int rows = 10_000;
        final String[] rowIds = rowIds(2 * rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        final List<LogMinerEvent> expected = new ArrayList<>();
        events.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        expected.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.INSERT, 0, rowIds[i], "i" + i));
        }
        for (int i = rows - 1; i >= 0; i--) {
            events.add(event(EventType.INSERT, 0, rowIds[rows + i], "j" + i));
            events.add(event(EventType.DELETE, 1, rowIds[rows + i], "v" + i));
            events.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
            expected.add(event(EventType.DELETE, 1, rowIds[rows + i], "v" + i));
            expected.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
        }

        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(filter.walks()).isEqualTo(2 * rows);
        assertThat(filter.steps()).isLessThanOrEqualTo(4 * rows);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackLargeNumberOfUnmatchedRows() throws Exception {
        // The rollback rows revert rows that are not in the transaction, so none is applied and each is reported; each
        // still steps back over the run of rollback rows before it at once
        final int rows = 2_000;
        final String[] rowIds = rowIds(rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        events.add(event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"));
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
        }

        final List<LogMinerEvent> expected = events;
        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(filter.walks()).isEqualTo(rows);
        assertThat(filter.steps()).isLessThanOrEqualTo(2 * rows);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackLargeNumberOfUnmatchedRowsAfterMultiRowInsert() throws Exception {
        // INSERT INTO MULTIROW SELECT LEVEL, 'kept' FROM DUAL CONNECT BY LEVEL <= 2000;
        // The rollback rows revert rows that are not rows of the statement, so none is applied and each is reported; the
        // rows of the statement are searched by row id rather than one by one for each rollback row
        final int rows = 2_000;
        final String[] rowIds = rowIds(2 * rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.INSERT, 0, rowIds[i], "1"));
        }
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.DELETE, 1, rowIds[rows + i], "u" + i));
        }

        final List<LogMinerEvent> expected = events;
        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(filter.walks()).isEqualTo(rows);
        // The rows of the statement are looked at twice, by the first search and when they are collected by row id
        assertThat(filter.steps()).isLessThanOrEqualTo(4 * rows);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackEveryOtherRowOfLargeMultiRowInsert() throws Exception {
        // INSERT INTO MULTIROW SELECT LEVEL, 'half kept' FROM DUAL CONNECT BY LEVEL <= 2000;
        // The rollback rows revert every other row of the statement, so none reverts the row after the one reverted
        // before it and each is resolved by a walk, which finds its row by row id
        final int rows = 2_000;
        final String[] rowIds = rowIds(rows);

        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        final List<LogMinerEvent> events = new ArrayList<>();
        final List<LogMinerEvent> expected = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            events.add(event(EventType.INSERT, 0, rowIds[i], "1"));
            if (i % 2 == 1) {
                expected.add(event(EventType.INSERT, 0, rowIds[i], "1"));
            }
        }
        for (int i = 0; i < rows; i += 2) {
            events.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
            expected.add(event(EventType.DELETE, 1, rowIds[i], "u" + i));
        }

        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(filter.walks()).isEqualTo(rows / 2);
        assertThat(filter.steps()).isLessThanOrEqualTo(4 * rows);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackRowOfMultiRowInsertTwice() throws Exception {
        // INSERT INTO MULTIROW SELECT LEVEL, 'kept' FROM DUAL CONNECT BY LEVEL <= 4;
        // The first two rollback rows revert rows that are not rows of the statement, so its rows are collected by row
        // id. A row of the statement is then reverted twice: the second time its row id is found for a row that is no
        // longer live, so the rows are collected again and the rollback row is reported rather than applied
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "1"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "1"),
                event(EventType.INSERT, 0, "EEEEEEEEEEEEEEEEEE", "1"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "2"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "3"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "4"),
                event(EventType.DELETE, 1, "HHHHHHHHHHHHHHHHHH", "5"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "1"),
                event(EventType.INSERT, 0, "EEEEEEEEEEEEEEEEEE", "1"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "2"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "3"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "4"),
                event(EventType.DELETE, 1, "HHHHHHHHHHHHHHHHHH", "5"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        // Every rollback row but the first one of the row
        assertThat(logInterceptor.countOccurrences("Manual investigation is required")).isEqualTo(4);
    }

    @Test
    @FixFor("debezium/dbz#3192")
    public void testRollbackRowsOfMultiRowInsertAfterItsLastRow() throws Exception {
        // INSERT INTO MULTIROW SELECT LEVEL, 'kept' FROM DUAL CONNECT BY LEVEL <= 4;
        // The first two rollback rows revert rows that are not rows of the statement, so its rows are collected by row
        // id. Its last row is then reverted, which leaves the row before it as the last one; the rollback rows that
        // follow are still resolved from the collected rows rather than by a search of the statement
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "1"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "1"),
                event(EventType.INSERT, 0, "EEEEEEEEEEEEEEEEEE", "1"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "2"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "3"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "4"),
                event(EventType.DELETE, 1, "HHHHHHHHHHHHHHHHHH", "5"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "1"),
                event(EventType.DELETE, 1, "FFFFFFFFFFFFFFFFFF", "2"),
                event(EventType.DELETE, 1, "GGGGGGGGGGGGGGGGGG", "3"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "4"),
                event(EventType.DELETE, 1, "HHHHHHHHHHHHHHHHHH", "5"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "6"), };

        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }

        final PartialRollbackFilter filter = (PartialRollbackFilter) PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction));
        final List<LogMinerEvent> result = new ArrayList<>();
        cache.forEachEventFiltered(transaction, filter, result::add);
        assertThat(result).containsExactly(expected);
        // The three rollback rows that revert no row of the statement
        assertThat(logInterceptor.countOccurrences("Manual investigation is required")).isEqualTo(3);
        // The other three rows of the statement are looked at by the search of the first rollback row and when they
        // are collected for the second, and by no rollback row after that; the walks look at nine events besides
        assertThat(filter.steps()).isEqualTo(15);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRollbackMultiRowInsertOutOfOrder() throws Exception {
        // When a rollback row does not revert the next row of the statement, it is resolved by the walk instead
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "2"),
                event(EventType.INSERT, 0, "EEEEEEEEEEEEEEEEEE", "2"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "3"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "3"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "3"),
                event(EventType.DELETE, 1, "EEEEEEEEEEEEEEEEEE", "3"),
                event(EventType.DELETE, 1, "DDDDDDDDDDDDDDDDDD", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testInternalEventAfterInsertOfSameRowIsNotReadByAnUndo() throws Exception {
        // Without LOB columns mined, an undo only reads an INTERNAL row after an UPDATE or INTERNAL row of the same
        // row, or after an event without a row id
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testInternalEventOfAnotherRowIsNotReadByAnUndo() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.INTERNAL, 0, "CCCCCCCCCCCCCCCCCC", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testInternalEventAfterAnInternalEventThatIsNotReadIsNotReadEither() throws Exception {
        // The second INTERNAL row follows one of the same row, but that one completes nothing, so neither does it
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.INTERNAL, 0, "CCCCCCCCCCCCCCCCCC", "3"),
                event(EventType.INTERNAL, 0, "CCCCCCCCCCCCCCCCCC", "4", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testRollbackLobWriteEndingInTwoInternalEvents() throws Exception {
        // CREATE TABLE DBZ1960_15(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_15 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ1960_15 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO DBZ1960_15 (ID) VALUES (2);
        // Version: 21c, with LOB columns mined and both INTERNAL rows stored: the block ends in the marker row and
        // the row-piece update without a table, and an undo reads the marker row only
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "6", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "7"),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "8"),
                event(EventType.UPDATE, 0, "CCCCCCCCCCCCCCCCCC", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "7"),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "8"),
                event(EventType.UPDATE, 0, "CCCCCCCCCCCCCCCCCC", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testBookkeepingInternalEventsAreIgnoredByAnUndo() throws Exception {
        // Every INTERNAL row is mined, so the rows the query used to leave out follow the INTERNAL row that completes
        // the rolled-back insert and precede its undo: an undo of an internal operation, one without a row location,
        // the final row of a statement with a sequence of one, and the unnamed operation 118
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.INTERNAL, 1, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.INTERNAL, 0, "CCCCCCAAAAAAAAAAAA", "4", null),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null, 1L),
                event(EventType.UNNAMED_OPCODE_118, 0, "BBBBBBBBBBBBBBBBBB", "6", null),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "7"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testInternalEventWithTheUndoFlagIsNotAnUndo() throws Exception {
        // CREATE TABLE DBZ1960_01(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR(50));
        // SAVEPOINT s1;
        // INSERT INTO DBZ1960_01 (ID, STR0) VALUES (1, 'STR0-1-0');
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 19c, with every INTERNAL row mined: the undo of the insert starts with an INTERNAL row with the undo
        // flag on another object, which marks nothing as undone
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INTERNAL, 1, "CCCCCCAAAAAAAAAAAA", "2", null),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testRestartOfACommittedStatementIsSuppliedOnce() throws Exception {
        // Captured from DBZ1960_25 on 19c: the committed UPDATE of EXT0 and XML0 before the savepoint was rolled back by
        // Oracle after its XML group and run again, both attempts were mined, and both were dispatched. The first attempt
        // reaches no row with a real row location, and is closed by an INTERNAL row with the undo flag on the LOB segment
        // that no undone change is next to; the second attempt repeats its changes and ends in the final INTERNAL row.
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e301.017c", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 4L),
                event(EventType.UPDATE, 0, "AAASmFAAMAAACtTAAA", "0x00001b.0005e307.0184", TABLE, 5L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e30a.0010", null, 1L),
                event(EventType.INTERNAL, 0, "AAASmGAAAAAAAAAAAA", "0x00001b.0005e621.0050", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e30a.0010", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0088", TABLE, 4L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0138", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0138", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0138", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0138", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e622.0088", TABLE, 2L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e635.00b4", TABLE, 4L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e635.00b4", TABLE, 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e635.00b4", TABLE, 1L),
                event(EventType.INTERNAL, 1, "AAASmGAAAAAAAAAAAA", "0x00001b.0005e647.0090", null, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e647.01a4", null, 1L),
                event(EventType.INTERNAL, 0, "AAASmGAAAAAAAAAAAA", "0x00001b.0005e648.01dc", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e647.01a4", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.0038", TABLE, 4L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.0038", TABLE, 2L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 4L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAASmFAAMAAACtTAAA", "0x00001b.0005e65c.014c", null, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65e.0010", null, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65f.0144", TABLE, 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65f.0144", TABLE, 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65f.0144", TABLE, 4L),
                event(EventType.UPDATE, 0, "AAASmFAAMAAACtTAAA", "0x00001b.0005e65f.01d0", TABLE, 5L),
                event(EventType.UPDATE, 1, "AAASmFAAMAAACtTAAA", "0x00001b.0005e660.01d0", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e662.0010", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmFAAMAAACtTAAB", "0x00001b.0005e662.00e0", TABLE, 2L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e301.017c", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e303.0094", TABLE, 4L),
                event(EventType.UPDATE, 0, "AAASmFAAMAAACtTAAA", "0x00001b.0005e307.0184", TABLE, 5L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e647.01a4", TABLE, 3L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e64a.00e8", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 4L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e65c.00c0", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASmFAAMAAACtTAAA", "0x00001b.0005e660.01d0", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005e662.0010", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmFAAMAAACtTAAB", "0x00001b.0005e662.00e0", TABLE, 2L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testRestartOfAStatementUndoneByASavepointRollbackLeavesNothing() throws Exception {
        // Captured from DBZ1960_13 on 23.26: the UPDATE of LOB0, EXT0 and XML0 after the savepoint was rolled back by Oracle
        // and run again before the transaction rolled back to the savepoint. The undo reverts the second attempt, so the
        // first attempt was dispatched with values that were never committed.
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4a.0180", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 4L),
                event(EventType.UPDATE, 0, "AAASW0AAAAAAAwOAAA", "0x000016.0004ad51.005c", TABLE, 5L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad55.0010", null, 1L),
                event(EventType.INTERNAL, 0, "AAASW1AAAAAAAAAAAA", "0x000016.0004afad.01b8", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad55.0010", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004afae.00c4", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAASW7AAAAAAAAAAAA", "0x000016.0004b20e.01b4", null, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004afae.0174", TABLE, 2L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004afae.0174", TABLE, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad55.0010", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b20f.01bc", TABLE, 5L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b210.007c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b210.007c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b210.007c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b210.007c", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b221.0184", TABLE, 1L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b221.0184", TABLE, 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b221.0184", TABLE, 1L),
                event(EventType.INTERNAL, 1, "AAASW7AAAAAAAAAAAA", "0x000016.0004b222.0074", null, 1L),
                event(EventType.INTERNAL, 1, "AAASW1AAAAAAAAAAAA", "0x000016.0004b222.01dc", null, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b224.0050", null, 1L),
                event(EventType.INTERNAL, 0, "AAASW1AAAAAAAAAAAA", "0x000016.0004b225.01dc", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b224.0050", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b226.00bc", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAASW7AAAAAAAAAAAA", "0x000016.0004b22f.0190", null, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b226.016c", TABLE, 2L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b226.016c", TABLE, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b224.0050", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b230.0198", TABLE, 5L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b231.0058", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b231.0058", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b231.0058", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b231.0058", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b242.0160", TABLE, 1L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b242.0160", TABLE, 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b242.0160", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASW0AAAAAAAwOAAA", "0x000016.0004b243.0010", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASW0AAAAAAAwOAAA", "0x000016.0004b245.0010", TABLE, 1L),
                event(EventType.INTERNAL, 1, "AAASW7AAAAAAAAAAAA", "0x000016.0004b246.0074", null, 1L),
                event(EventType.INTERNAL, 1, "AAASW1AAAAAAAAAAAA", "0x000016.0004b246.01dc", null, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b248.0010", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASW0AAAAAAAwOAAB", "0x000016.0004b248.00e4", TABLE, 2L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4a.0180", TABLE, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004ad4d.00fc", TABLE, 4L),
                event(EventType.UPDATE, 0, "AAASW0AAAAAAAwOAAA", "0x000016.0004ad51.005c", TABLE, 5L),
                event(EventType.UPDATE, 1, "AAASW0AAAAAAAwOAAA", "0x000016.0004b245.0010", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x000016.0004b248.0010", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASW0AAAAAAAwOAAB", "0x000016.0004b248.00e4", TABLE, 2L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testRestartEndingInTheUnnamedOperationIsSuppliedOnce() throws Exception {
        // Captured from DBZ1960_29 on 19c: the committed UPDATE of EXT0 was rolled back by Oracle after its LOB writes, where
        // the first attempt's LOB_TRIM is mined as the unnamed operation 118, and run again; the later UPDATE of STR0 is undone
        // by the rollback to the savepoint.
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f36a.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f36f.0010", TABLE, 2L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f371.0010", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5bf.0098", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f371.0010", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c0.00cc", TABLE, 4L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c1.015c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c1.015c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c1.015c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c1.015c", TABLE, 1L),
                event(EventType.UNNAMED_OPCODE_118, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5d9.0010", null, 2L),
                event(EventType.INTERNAL, 1, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5da.0074", null, 3L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5dd.0070", null, 2L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.009c", TABLE, 4L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.009c", TABLE, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f2.0100", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f2.0178", null, 4L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f3.00e0", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f4.0030", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f4.0124", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAB", "0x00001b.0005f5f4.01c8", TABLE, 2L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f36a.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f36f.0010", TABLE, 2L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 1L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 3L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.014c", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f4.0030", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f4.0124", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAB", "0x00001b.0005f5f4.01c8", TABLE, 2L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testRestartWithoutLobColumnsMinedHasNothingToLeaveOut() throws Exception {
        // Captured from DBZ2666_1 on 19c with lob.enabled=false: the DBMS_LOB block after the savepoint was rolled back by
        // Oracle and run again, but without LOB columns mined its attempts are only INTERNAL rows, which are never read.
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.000595ed.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASkdAAMAAABE3AAA", "0x00001b.000595f2.0010", TABLE, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.000595f4.0010", null, 1L),
                event(EventType.INTERNAL, 0, "AAASkeAAAAAAAAAAAA", "0x00001b.00059843.004c", null, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.00059843.0148", TABLE, 4L),
                event(EventType.UNNAMED_OPCODE_118, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.00059851.01c8", null, 2L),
                event(EventType.INTERNAL, 1, "AAASkeAAAAAAAAAAAA", "0x00001b.00059853.003c", null, 3L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.00059854.00ec", null, 1L),
                event(EventType.INTERNAL, 0, "AAASkeAAAAAAAAAAAA", "0x00001b.00059859.0050", null, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005985a.0144", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005985a.0144", TABLE, 2L),
                event(EventType.INTERNAL, 0, "AAASkdAAMAAABE3AAA", "0x00001b.00059867.0070", null, 4L),
                event(EventType.UPDATE, 1, "AAASkdAAMAAABE3AAA", "0x00001b.0005986a.00c8", TABLE, 1L),
                event(EventType.INTERNAL, 1, "AAASkeAAAAAAAAAAAA", "0x00001b.0005986b.01d0", null, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005986d.012c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASkdAAMAAABE3AAB", "0x00001b.0005986d.01d0", TABLE, 2L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.000595ed.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASkdAAMAAABE3AAA", "0x00001b.000595f2.0010", TABLE, 2L),
                event(EventType.UPDATE, 1, "AAASkdAAMAAABE3AAA", "0x00001b.0005986a.00c8", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005986d.012c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASkdAAMAAABE3AAB", "0x00001b.0005986d.01d0", TABLE, 2L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testRestartWithAnUpdateHeadIsSuppliedOnceWithoutLobColumnsMined() throws Exception {
        // The DBZ1960_29 capture as stored with lob.enabled=false: each attempt of the restarted UPDATE of EXT0 starts with
        // the UPDATE with an empty row id that holds its inline values, which is the only change of the abandoned attempt.
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f36a.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f36f.0010", TABLE, 2L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f371.0010", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5bf.0098", null, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5c0.00cc", TABLE, 4L),
                event(EventType.UNNAMED_OPCODE_118, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5d9.0010", null, 2L),
                event(EventType.INTERNAL, 1, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5da.0074", null, 3L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 1L),
                event(EventType.INTERNAL, 0, "AAASmYAAAAAAAAAAAA", "0x00001b.0005f5dd.0070", null, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.009c", TABLE, 4L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5df.009c", TABLE, 2L),
                event(EventType.INTERNAL, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f2.0100", TABLE, 3L),
                event(EventType.INTERNAL, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f2.0178", null, 4L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f3.00e0", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f4.0030", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f4.0124", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAB", "0x00001b.0005f5f4.01c8", TABLE, 2L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f36a.017c", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAA", "0x00001b.0005f36f.0010", TABLE, 2L),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5db.0120", TABLE, 1L),
                event(EventType.UPDATE, 1, "AAASmVAAMAAABtnAAA", "0x00001b.0005f5f4.0030", TABLE, 1L),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "0x00001b.0005f5f4.0124", TABLE, 1L),
                event(EventType.UPDATE, 0, "AAASmVAAMAAABtnAAB", "0x00001b.0005f5f4.01c8", TABLE, 2L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testAbandonedAttemptWithoutItsReExecutionIsKept() throws Exception {
        // The run of INTERNAL rows with the undo flag closes an unfinished LOB statement, but what follows is not a repeat
        // of it, so nothing is left out
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1", TABLE, 1L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "2", TABLE, 3L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3", TABLE, 1L),
                event(EventType.INTERNAL, 1, "AAASmYAAAAAAAAAAAA", "4", null, 3L),
                event(EventType.INSERT, 0, "AAASmVAAMAAABtnAAB", "5", TABLE, 1L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1", TABLE, 1L),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "2", TABLE, 3L),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3", TABLE, 1L),
                event(EventType.INSERT, 0, "AAASmVAAMAAABtnAAB", "5", TABLE, 1L), };
        assertThat(changes(cache(events))).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("is not followed by its re-execution")).isTrue();
    }

    // Supported without INTERNAL

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateOutOfLineWithoutInternal() throws Exception {
        // CREATE TABLE DBZ1960_19(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_19 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ1960_19 SET LOB0 = RPAD('LOB0-1-', 1985, '0') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testInsertEmptyWithoutInternalAndRollbackUpdateScalar() throws Exception {
        // CREATE TABLE DBZ1960_20(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB);
        // INSERT INTO DBZ1960_20 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', EMPTY_CLOB());
        // SAVEPOINT s1;
        // UPDATE DBZ1960_20 SET STR0 = 'STR0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateEmptyWithoutInternalAndRollbackUpdateInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_21(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, LOB1 CLOB);
        // INSERT INTO DBZ1960_21 (ID, LOB0, LOB1) VALUES (1, NULL, NULL);
        // UPDATE DBZ1960_21 SET LOB0 = EMPTY_CLOB(), LOB1 = EMPTY_CLOB() WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_21 SET LOB0 = RPAD('LOB0-1-', 1985, '2'), LOB1 = 'LOB1-1-2' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "7"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateOutOfLineWithoutInternalAndRollbackUpdateInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_22(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_22 (ID, LOB0, EXT0) VALUES (1, 'LOB0-1-0', 'EXT0-1-0');
        // UPDATE DBZ1960_22 SET LOB0 = RPAD('LOB0-1-', 1985, '1') WHERE ID = 1
        // SAVEPOINT s1;
        // UPDATE DBZ1960_22 SET LOB0 = 'LOB0-1-2', EXT0 = RPAD('EXT0-1-', 4000, '2') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testInsertOutOfLineWithoutInternalAndRollbackUpdateScalar() throws Exception {
        // CREATE TABLE DBZ1960_23(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB);
        // INSERT INTO DBZ1960_23 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', RPAD('LOB0-1-', 1985, '0'));
        // SAVEPOINT s1;
        // UPDATE DBZ1960_23 SET STR0 = 'STR0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateXmlWithoutInternalAndRollbackUpdateInlineAndOutOfLine() throws Exception {
        // CREATE TABLE DBZ1960_24(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, EXT0 VARCHAR2(8000), LOB0 CLOB);
        // INSERT INTO DBZ1960_24 (ID, XML0, EXT0, LOB0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), 'EXT0-1-0', 'LOB0-1-0');
        // UPDATE DBZ1960_24 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_24 SET EXT0 = 'EXT0-1-2', LOB0 = RPAD('LOB0-1-', 1985, '2') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "7"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateOutOfLineAndXmlWithoutInternalAndRollbackUpdateInlineAndXml() throws Exception {
        // CREATE TABLE DBZ1960_25(ID NUMERIC(9,0) PRIMARY KEY, EXT0 VARCHAR2(8000), XML0 XMLTYPE);
        // INSERT INTO DBZ1960_25 (ID, EXT0, XML0) VALUES (1, 'EXT0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'));
        // UPDATE DBZ1960_25 SET EXT0 = RPAD('EXT0-1-', 4000, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_25 SET EXT0 = 'EXT0-1-2', XML0 = XMLTYPE('<XML0><ID>1</ID><V>2</V></XML0>') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1", 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2", 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2", 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2", 4L),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3", 5L),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4", 3L),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5", 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "6", 4L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6", 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "6", 1L),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "7", null, 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "8", 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "8", 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "8", 4L),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "9", 5L),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "10", 1L), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1", 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "2", 2L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2", 3L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "2", 4L),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3", 5L),
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "4", 3L),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5", 1L),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "6", 4L),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6", 1L),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "6", 1L),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "10"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackLobWriteWithoutInternal() throws Exception {
        // CREATE TABLE DBZ1960_26(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_26 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ1960_26 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackLobTrimWithoutInternal() throws Exception {
        // CREATE TABLE DBZ1960_27(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ1960_27 (ID, LOB0) VALUES (1, 'LOB0-1-00');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ1960_27 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.TRIM(loc, 8);
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                // event(EventType.LOB_TRIM, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    // Not supported without INTERNAL: silently remove valid events because the event sequence is ambiguous

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateEmptyWithoutInternalAndRollbackUpdateScalar() throws Exception {
        // CREATE TABLE DBZ1960_28(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB);
        // INSERT INTO DBZ1960_28 (ID, STR0) VALUES (1, 'STR0-1-0');
        //
        // With INTERNAL:
        // UPDATE DBZ1960_28 SET STR0 = 'STR0-1-1', LOB0 = EMPTY_CLOB() WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_28 SET STR0 = 'STR0-1-2' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        //
        // Without INTERNAL:
        // SAVEPOINT s1;
        // UPDATE DBZ1960_28 SET STR0 = 'STR0-1-1', LOB0 = 'LOB0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                // event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateOutOfLineWithoutInternalAndRollbackUpdateScalar() throws Exception {
        // CREATE TABLE DBZ1960_29(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, EXT0 VARCHAR2(8000));
        // INSERT INTO DBZ1960_29 (ID, STR0, LOB0) VALUES (1, 'STR0-1-0', EMPTY_CLOB());
        //
        // With INTERNAL:
        // UPDATE DBZ1960_29 SET EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_29 SET STR0 = 'STR0-1-2' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        //
        // Without INTERNAL:
        // SAVEPOINT s1;
        // UPDATE DBZ1960_29 SET LOB0 = 'LOB0-1-1', EXT0 = RPAD('EXT0-1-', 4000, '1') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                // event(EventType.EXTENDED_STRING_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.EXTENDED_STRING_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateEmptyWithoutInternalAndRollbackUpdateInlineAndXml() throws Exception {
        // CREATE TABLE DBZ1960_30(ID NUMERIC(9,0) PRIMARY KEY, STR0 VARCHAR2(50), LOB0 CLOB, XML0 XMLTYPE);
        // INSERT INTO DBZ1960_30 (ID, STR0, XML0) VALUES (1, 'STR0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'));
        //
        // With INTERNAL:
        // UPDATE DBZ1960_30 SET STR0 = 'STR0-1-1', LOB0 = EMPTY_CLOB() WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_30 SET LOB0 = 'LOB0-1-2', XML0 = XMLTYPE('<XML0><ID>1</ID><V>2</V></XML0>') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        //
        // Without INTERNAL:
        // SAVEPOINT s1;
        // UPDATE DBZ1960_30 SET STR0 = 'STR0-1-1', LOB0 = 'LOB0-1-1', XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                // event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testUpdateXmlWithoutInternalAndRollbackUpdateInlineAndXml() throws Exception {
        // CREATE TABLE DBZ1960_31(ID NUMERIC(9,0) PRIMARY KEY, XML0 XMLTYPE, XML1 XMLTYPE, LOB0 CLOB);
        // INSERT INTO DBZ1960_31 (ID, XML0, XML1, LOB0) VALUES (1, XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'), XMLTYPE('<XML1><ID>1</ID><V>0</V></XML1>'), 'LOB0-1-0');
        //
        // With INTERNAL:
        // UPDATE DBZ1960_31 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ1960_31 SET XML1 = XMLTYPE('<XML1><ID>1</ID><V>2</V></XML1>'), LOB0 = 'LOB0-1-2' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        //
        // Without INTERNAL:
        // SAVEPOINT s1;
        // UPDATE DBZ1960_31 SET XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>'), XML1 = XMLTYPE('<XML1><ID>1</ID><V>1</V></XML1>'), LOB0 = 'LOB0-1-1' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                // event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "5"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    // Manual investigation is required

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertScalarWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertEmptyWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateScalarWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateEmptyWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateInlineWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateOutOfLineWithUnexpectedOperation() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "3", null),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertScalarWithUnexpectedRowId() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackInsertScalarWithUnexpectedTable() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        // The event immediately preceding the undo belongs to another table, so the undo cannot be attributed
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2", OTHER_TABLE),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2", OTHER_TABLE),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("has a different TABLE_NAME '" + OTHER_TABLE + "'")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRollbackWarningTracesTheRollbackEventWhenTraceIsEnabled() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogInterceptor traceInterceptor = new LogInterceptor(Loggings.class);
        traceInterceptor.setLoggerLevel(Loggings.class, Level.TRACE);
        cache(new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2", OTHER_TABLE),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), });
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(traceInterceptor.containsMessage("Source of warning is record")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRollbackWarningDoesNotTraceTheRollbackEventWhenTraceIsDisabled() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogInterceptor traceInterceptor = new LogInterceptor(Loggings.class);
        traceInterceptor.setLoggerLevel(Loggings.class, Level.DEBUG);
        cache(new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2", OTHER_TABLE),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), });
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(traceInterceptor.containsMessage("Source of warning is record")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3226")
    public void testRollbackInsertOutsideOfMultiRowInsert() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        // The undo row reverts no row of the multi-row insert directly before it, and the search for its row
        // stops at the statement's first row, rather than reverting a row of an earlier statement
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "BBBBBBBBBBBBBBBBBB", "1"),
                event(EventType.INSERT, 0, "CCCCCCCCCCCCCCCCCC", "2"),
                event(EventType.INSERT, 0, "DDDDDDDDDDDDDDDDDD", "2"),
                event(EventType.DELETE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("has a different ROW_ID 'DDDDDDDDDDDDDDDDDD'")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testRollbackUpdateOutOfLineWithUnexpectedTable() throws Exception {
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        // The INTERNAL event is matched, but the empty-ROW_ID event before it belongs to another table. Without the
        // guard it would be taken as the inline part of the same statement and removed along with the INTERNAL event.
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "2", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "3"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("unexpected TABLE_NAME '" + OTHER_TABLE + "'")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    // Requires log.mining.include.internal.events=true when lob.enabled=false

    @Test
    @FixFor("debezium/dbz#2666")
    public void testRollbackUpdateOutOfLineWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_1(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ2666_1 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ2666_1 SET LOB0 = RPAD('LOB0-1-', 1985, '0') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                // With both lob.enabled=false and log.mining.include.internal.events=false,
                // the following event will be removed as it will be the closest event to the rollback event,
                // since no events from the rolled-back statement are present.
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // The INTERNAL row that ends a SQL update of an out-of-line LOB value is the row-piece update, which carries no table
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testUpdateEmptyAndRollbackUpdateOutOfLineWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_2(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ2666_2 (ID, LOB0) VALUES (1, NULL);
        // UPDATE DBZ2666_2 SET LOB0 = EMPTY_CLOB() WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ2666_2 SET LOB0 = RPAD('LOB0-1-', 1985, '2') WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                // With both lob.enabled=false and log.mining.include.internal.events=false,
                // the following event will be removed as it will be merged with the rolled-back INTERNAL.
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // The INTERNAL row that ends a SQL update of an out-of-line LOB value is the row-piece update, which carries no table
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                // event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                // The INTERNAL row that ends a SQL update of an out-of-line LOB value is the row-piece update, which carries no table
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "7", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testUpdateEmptyAndRollbackUpdateInlineAndOutOfLineWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_3(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB, LOB1 CLOB);
        // INSERT INTO DBZ2666_3 (ID, LOB0, LOB1) VALUES (1, NULL, NULL);
        // UPDATE DBZ2666_3 SET LOB0 = EMPTY_CLOB(), LOB1 = EMPTY_CLOB() WHERE ID = 1;
        // SAVEPOINT s1;
        // UPDATE DBZ2666_3 SET LOB0 = RPAD('LOB0-1-', 1985, '2'), LOB1 = 'LOB1-1-2' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 26ai Free Release 23.26.2.0.0
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                // With both lob.enabled=false and log.mining.include.internal.events=false,
                // the following event will be removed as it will be merged with the rolled-back UPDATE.
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // The INTERNAL row that ends a SQL update of an out-of-line LOB value is the row-piece update, which carries no table
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                // event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "6"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "7"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "4", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testRollbackUpdateScalarAndLobWriteWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_4(ID NUMERIC(9,0) PRIMARY KEY, VAL VARCHAR2(20), LOB0 CLOB);
        // INSERT INTO DBZ2666_4 (ID, VAL, LOB0) VALUES (1, 'a', 'LOB0-1-0');
        // SAVEPOINT s1;
        // UPDATE DBZ2666_4 SET VAL = 'b' WHERE ID = 1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_4 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 19c, with lob.enabled=false: the first undo covers both INTERNAL rows of the block, so the
        // second undo reaches the scalar update
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                // event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "6"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "7", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "9"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testRollbackInsertAndLobWriteWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_5(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ2666_5 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // INSERT INTO DBZ2666_5 (ID, LOB0) VALUES (2, 'LOB0-2-0');
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_5 WHERE ID = 2 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-2-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 19c, with lob.enabled=false: the undo of the insert is a DELETE,
        // and the undo of the LOB write is an UPDATE
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 0, "CCCCCCCCCCCCCCCCCC", "4"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "CCCCCCCCCCCCCCCCCC", "5"),
                // event(EventType.LOB_WRITE, 0, "CCCCCCCCCCCCCCCCCC", "6"),
                event(EventType.INTERNAL, 0, "CCCCCCCCCCCCCCCCCC", "7"),
                event(EventType.INTERNAL, 0, "CCCCCCCCCCCCCCCCCC", "8", null),
                event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "9"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "10"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "CCCCCCCCCCCCCCCCCC", "9"),
                event(EventType.DELETE, 1, "CCCCCCCCCCCCCCCCCC", "10"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testRollbackLobTrimWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_6(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ2666_6 (ID, LOB0) VALUES (1, 'LOB0-1-00');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_6 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.TRIM(loc, 8);
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 19c, with lob.enabled=false: the block ends in the row-piece update alone, which carries no table
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                // event(EventType.LOB_TRIM, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testRollbackTwoLobWritesWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_7(ID NUMERIC(9,0) PRIMARY KEY, LOB0 CLOB);
        // INSERT INTO DBZ2666_7 (ID, LOB0) VALUES (1, 'LOB0-1-0');
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_7 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_7 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1986, RPAD('LOB0-1-', 1985, '1'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // Version: 19c, with lob.enabled=false: each block ends in a marker row with the table and the row-piece
        // update without one, so the first undo must stop at the end of the first block
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "3"),
                // event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "4"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "5"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "6", null),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "7"),
                // event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "9"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "10", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "11"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "12"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "11"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "12"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testUpdateOutOfLineAndXmlAndRollbackLobWriteWithLobDisabled() throws Exception {
        // CREATE TABLE DBZ2666_8(ID NUMERIC(9,0) PRIMARY KEY, VAL VARCHAR2(20), LOB0 CLOB, XML0 XMLTYPE);
        // INSERT INTO DBZ2666_8 (ID, VAL, LOB0, XML0) VALUES (1, 'a', 'LOB0-1-0', XMLTYPE('<XML0><ID>1</ID><V>0</V></XML0>'));
        // UPDATE DBZ2666_8 SET VAL = 'b', LOB0 = RPAD('LOB0-1-', 1985, '1'), XML0 = XMLTYPE('<XML0><ID>1</ID><V>1</V></XML0>') WHERE ID = 1;
        // SAVEPOINT s1;
        // DECLARE
        // loc CLOB;
        // BEGIN
        // SELECT LOB0 INTO loc FROM DBZ2666_8 WHERE ID = 1 FOR UPDATE;
        // DBMS_LOB.WRITE(loc, 1985, 1, RPAD('LOB0-1-', 1985, '2'));
        // END;
        // ROLLBACK TO SAVEPOINT s1;
        // With lob.enabled=false: the final INTERNAL of the update has SEQUENCE# = 1 and is not mined, so the update
        // ends in an empty row id and the undo must stop at the marker row of the block
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // event(EventType.SELECT_LOB_LOCATOR, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                // event(EventType.LOB_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "4"),
                // event(EventType.XML_BEGIN, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                // event(EventType.XML_WRITE, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                // event(EventType.XML_END, 0, "AAAAAAAAAAAAAAAAAA", "5"),
                // event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "6", null), // SEQUENCE#=1
                // event(EventType.SELECT_LOB_LOCATOR, 0, "BBBBBBBBBBBBBBBBBB", "7"),
                // event(EventType.LOB_WRITE, 0, "BBBBBBBBBBBBBBBBBB", "8"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "9"),
                event(EventType.INTERNAL, 0, "BBBBBBBBBBBBBBBBBB", "10", null),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "11"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AAAAAAAAAAAAAAAAAA", "1"),
                event(EventType.UPDATE, 0, "BBBBBBBBBBBBBBBBBB", "2"),
                event(EventType.UPDATE, 0, "AAAAAAAAAAAAAAAAAA", "3"),
                event(EventType.UPDATE, 1, "BBBBBBBBBBBBBBBBBB", "11"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("The INTERNAL events of the transaction may be missing")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void testRollbackInsertsIntoHeapAndIndexOrganizedTables() throws Exception {
        // CREATE TABLE ORD (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20));
        // CREATE TABLE TXN_IOT (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20)) ORGANIZATION INDEX;
        // INSERT INTO ORD VALUES (990, 'keep');
        // SAVEPOINT s1;
        // INSERT INTO ORD VALUES (991, 'undone');
        // INSERT INTO TXN_IOT VALUES (991, 'undone');
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO ORD VALUES (992, 'keep');
        // Version: 12c EE 12.2.0.1, the rows from the second INSERT on as mined by the reporter of debezium/dbz#2785
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAC", "1"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "2"),
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "3", OTHER_TABLE),
                // The undo of the index-organized table insert, which carries its row id
                event(EventType.INTERNAL, 1, "AABVamAAAAAAAAAAAA", "4", null, 1L),
                // The undo of the primary key index entry of the heap table insert
                event(EventType.INTERNAL, 1, "AABVakAAAAAAAAAAAA", "5", null, 1L),
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAD", "6"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "7"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAC", "1"),
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAD", "6"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "7"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void testRollbackInsertIntoIndexOrganizedTable() throws Exception {
        // CREATE TABLE TXN_IOT (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20)) ORGANIZATION INDEX;
        // INSERT INTO TXN_IOT VALUES (1, 'keep');
        // SAVEPOINT s1;
        // INSERT INTO TXN_IOT VALUES (2, 'undone');
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO ORD VALUES (91, 'keep');
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "2", OTHER_TABLE),
                event(EventType.INTERNAL, 1, "AABVamAAAAAAAAAAAA", "3", null, 1L),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "4"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "4"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void testRollbackDeleteAndInsertOnIndexOrganizedTable() throws Exception {
        // CREATE TABLE TXN_IOT (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20)) ORGANIZATION INDEX;
        // INSERT INTO TXN_IOT VALUES (1, 'keep');
        // INSERT INTO TXN_IOT VALUES (3, 'keep');
        // SAVEPOINT s1;
        // DELETE FROM TXN_IOT WHERE ID = 1;
        // INSERT INTO TXN_IOT VALUES (2, 'undone');
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO ORD VALUES (91, 'keep');
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "2", OTHER_TABLE),
                event(EventType.DELETE, 0, "AABVamAAAAAAAAAAAA", "3", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "4", OTHER_TABLE),
                event(EventType.INTERNAL, 1, "AABVamAAAAAAAAAAAA", "5", null, 1L),
                event(EventType.INTERNAL, 1, "AABVamAAAAAAAAAAAA", "6", null, 1L),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "7"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "1", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVamAAAAAAAAAAAA", "2", OTHER_TABLE),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAD", "7"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2785")
    public void testRollbackUpdateOnIndexOrganizedTableBetweenNestedSavepoints() throws Exception {
        // CREATE TABLE ORD (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20));
        // CREATE TABLE TXN_IOT (ID NUMBER(9,0) PRIMARY KEY, VAL VARCHAR2(20)) ORGANIZATION INDEX;
        // INSERT INTO TXN_IOT VALUES (1, 'keep');
        // COMMIT;
        // SAVEPOINT s1;
        // INSERT INTO ORD VALUES (2, 'undone');
        // SAVEPOINT s2;
        // INSERT INTO ORD VALUES (3, 'undone');
        // ROLLBACK TO SAVEPOINT s2;
        // UPDATE TXN_IOT SET VAL = 'undone' WHERE ID = 1;
        // ROLLBACK TO SAVEPOINT s1;
        // INSERT INTO ORD VALUES (91, 'keep');
        LogInterceptor logInterceptor = new LogInterceptor(PartialRollbackFilter.class);
        LogMinerEvent[] events = new LogMinerEvent[]{
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAA", "1"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAB", "2"),
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAB", "3"),
                // An update of an index-organized table has no undo row
                event(EventType.UPDATE, 0, "AABVamAAAAAAAAAAAA", "4", OTHER_TABLE),
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAA", "5"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAC", "6"), };
        LogMinerEvent[] expected = new LogMinerEvent[]{
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAB", "3"),
                event(EventType.DELETE, 1, "AABVajAAGAAB7IDAAA", "5"),
                event(EventType.INSERT, 0, "AABVajAAGAAB7IDAAC", "6"), };
        assertThat(cache(events)).isEqualTo(expected);
        assertThat(logInterceptor.containsWarnMessage("Manual investigation is required")).isFalse();
    }

    // UNSUPPORTED rows, the undo of a change to a piece of a chained row other than the first one

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfOnlyChangeOfRow() throws Exception {
        final LogMinerEvent before = event(EventType.UPDATE, 0, ROW_1, "1");
        final LogMinerEvent after = event(EventType.UPDATE, 0, ROW_1, "5");
        assertThat(mined(
                before,
                event(EventType.UPDATE, 0, ROW_2, "2"),
                event(EventType.UPDATE, 0, ROW_3, "3"),
                event(EventType.UNSUPPORTED, 1, ROW_3, "4"),
                event(EventType.UNSUPPORTED, 1, ROW_2, "4"),
                after)).containsExactly(before, after);
        assertThat(isUnresolvedWarned()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoFilterCanBeCreatedAgain() throws Exception {
        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        final LogMinerEvent kept = event(EventType.UPDATE, 0, ROW_2, "2");
        assertThat(mined(cache, transaction, event(EventType.UPDATE, 0, ROW_1, "1"), kept, event(EventType.UNSUPPORTED, 1, ROW_1, "3")))
                .containsExactly(kept);
        assertThat(events(cache, transaction)).containsExactly(kept);
        assertThat(isUnresolvedWarned()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfRowWithSeveralChangesKeepsAllOfThem() throws Exception {
        // The committed change is before the undone one, or after it
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"),
                event(EventType.UPDATE, 0, ROW_1, "2"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "3"));
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "2"),
                event(EventType.UPDATE, 0, ROW_1, "3"));
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoReturnedAfterLaterChangesOfItsRow() throws Exception {
        // UPDATE A (F1); SAVEPOINT s; UPDATE B (F4); UPDATE A (F2); ROLLBACK TO SAVEPOINT s; UPDATE A (F6); UPDATE B (F5);
        // LogMiner returns the undo of F2 after the committed F6, which is the last change of its row by then
        // Version: 19.3 and 26ai Free Release 23.26
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"),
                event(EventType.UPDATE, 0, ROW_2, "2"),
                event(EventType.UPDATE, 0, ROW_1, "3"),
                event(EventType.UNSUPPORTED, 1, ROW_2, "4"),
                event(EventType.UPDATE, 0, ROW_1, "5"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "4"),
                event(EventType.UPDATE, 0, ROW_2, "6"));
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoWithTwoUndoRowsOrTwoKindsOfUndo() throws Exception {
        // Two undone changes, of which only one is in the buffer
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "2"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "3"));

        // The change that an ordinary undo leaves out still counts, so the other one is kept
        final LogMinerEvent kept = event(EventType.UPDATE, 0, ROW_1, "1");
        final LogMinerEvent undo = event(EventType.UPDATE, 1, ROW_1, "3");
        assertThat(mined(kept, event(EventType.UPDATE, 0, ROW_1, "2"), undo, event(EventType.UNSUPPORTED, 1, ROW_1, "4"))).containsExactly(kept, undo);

        // SAVEPOINT s1;
        // UPDATE T SET C = 'X' WHERE ID = 22; -- the second row piece
        // UPDATE T SET A = 'Z' WHERE ID = 5;
        // UPDATE T SET A = 'Y' WHERE ID = 22;
        // ROLLBACK TO SAVEPOINT s1;
        // The ordinary undo rows are resolved as if the UNSUPPORTED row was not there, whose change is still emitted
        final LogMinerEvent secondPiece = event(EventType.UPDATE, 0, ROW_1, "1");
        final LogMinerEvent undoOfRow1 = event(EventType.UPDATE, 1, ROW_1, "4");
        final LogMinerEvent undoOfRow2 = event(EventType.UPDATE, 1, ROW_2, "5");
        assertThat(mined(secondPiece, event(EventType.UPDATE, 0, ROW_2, "2"), event(EventType.UPDATE, 0, ROW_1, "3"),
                undoOfRow1, undoOfRow2, event(EventType.UNSUPPORTED, 1, ROW_1, "6"))).containsExactly(secondPiece, undoOfRow1, undoOfRow2);
        assertThat(isUnresolvedWarned()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoDoesNotLeaveOutOtherChanges() throws Exception {
        // An INSERT or DELETE of the row
        assertAllKept(event(EventType.INSERT, 0, ROW_1, "1"), event(EventType.UNSUPPORTED, 1, ROW_1, "2"));
        assertAllKept(event(EventType.DELETE, 0, ROW_1, "1"), event(EventType.UNSUPPORTED, 1, ROW_1, "2"));
        assertAllKept(event(EventType.INSERT, 0, ROW_1, "1"), event(EventType.UPDATE, 0, ROW_1, "2"), event(EventType.UNSUPPORTED, 1, ROW_1, "3"));
        // A change after the undo, or of another table
        assertAllKept(event(EventType.UNSUPPORTED, 1, ROW_1, "1"), event(EventType.UPDATE, 0, ROW_1, "2"));
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1", OTHER_TABLE), event(EventType.UNSUPPORTED, 1, ROW_1, "2"));
        // A change of the table without a row location can be of any row
        assertAllKept(event(EventType.UPDATE, 0, "AABVajAAAAAAAAAAAA", "1"), event(EventType.UPDATE, 0, ROW_1, "2"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "3"));
        // An UNSUPPORTED row without the undo flag is a change of the row, or of an unknown one
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"), event(EventType.UNSUPPORTED, 0, ROW_1, "2"), event(EventType.UNSUPPORTED, 1, ROW_1, "3"));
        assertAllKept(event(EventType.UPDATE, 0, ROW_1, "1"), event(EventType.UNSUPPORTED, 0, "AAAAAAAAAAAAAAAAAA", "2"),
                event(EventType.UNSUPPORTED, 1, ROW_1, "3"));
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfRowWithoutChangesIsNotWarnedAbout() throws Exception {
        final LogMinerEvent other = event(EventType.UPDATE, 0, ROW_1, "1");
        assertThat(mined(other, event(EventType.UNSUPPORTED, 1, ROW_2, "2"), event(EventType.UNSUPPORTED, 1, "AAAAAAAAAAAAAAAAAA", "3")))
                .containsExactly(other);
        assertThat(isUnresolvedWarned()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfTransactionNotReadFromItsStart() throws Exception {
        final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        final Transaction transaction = transaction("1");
        transaction.getUnsupportedUndoRows().markIncomplete();
        final LogMinerEvent update = event(EventType.UPDATE, 0, ROW_1, "1");
        assertThat(mined(cache, transaction, update, event(EventType.UNSUPPORTED, 1, ROW_1, "2"))).containsExactly(update);

        // The rows noted by an earlier mining pass are read again
        final Transaction reread = transaction("2");
        for (int pass = 0; pass < 2; pass++) {
            cache.resetTransactionToStart(reread);
            note(reread, event(EventType.UNSUPPORTED, 1, ROW_2, "1"));
        }
        assertThat(mined(cache, reread, event(EventType.UPDATE, 0, ROW_1, "1"), event(EventType.UNSUPPORTED, 1, ROW_1, "2"))).isEmpty();
    }

    @Test
    @Timeout(30)
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfManyRowsIsLinear() throws Exception {
        final String[] rowIds = rowIds(20_000);
        final LogMinerEvent[] rows = new LogMinerEvent[2 * rowIds.length];
        for (int i = 0; i < rowIds.length; i++) {
            rows[i] = event(EventType.UPDATE, 0, rowIds[i], "1");
            rows[rows.length - 1 - i] = event(EventType.UNSUPPORTED, 1, rowIds[i], "2");
        }
        assertThat(mined(rows)).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoIsOnlyResolvedForTablesWithOrdinaryColumns() {
        for (String type : List.of("NUMBER", "VARCHAR2", "TIMESTAMP(6) WITH TIME ZONE", "INTERVAL DAY(2) TO SECOND(6)")) {
            assertThat(isResolvable(type, OracleTypes.OTHER, 100, true)).as(type).isTrue();
        }
        for (String type : List.of("CLOB", "BLOB", "XMLTYPE", "LONG", "JSON", "BOOLEAN", "BFILE", "ANYDATA", "MY_OBJECT")) {
            assertThat(isResolvable(type, OracleTypes.OTHER, 100, false)).as(type).isFalse();
        }
        // A column whose values LogMiner can replace by a placeholder is not ordinary, whatever the database reports
        assertThat(isResolvable("VARCHAR2", OracleTypes.VARCHAR, 4001, false)).isFalse();
        assertThat(isResolvable("RAW", OracleTypes.RAW, 2000, false)).isTrue();
        assertThat(isResolvable("RAW", OracleTypes.RAW, 2001, false)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoIsNotResolvedForStringColumnsThatMayBeExtended() {
        // Without MAX_STRING_SIZE=EXTENDED no string column is stored as a LOB
        assertThat(isResolvable("VARCHAR2", OracleTypes.VARCHAR, 4000, false)).isTrue();
        // Without a byte length a column may be an extended string, by the length semantics or the character set
        for (String type : List.of("VARCHAR2", "NVARCHAR2")) {
            assertThat(isResolvable(type, OracleTypes.VARCHAR, 1000, true)).as(type).isTrue();
            assertThat(isResolvable(type, OracleTypes.VARCHAR, 1001, true)).as(type).isFalse();
            assertThat(isResolvable(type, OracleTypes.VARCHAR, Column.UNSET_INT_VALUE, true)).as(type).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoTableDefinitionIsEvaluatedOnceUntilItChanges() {
        final UnsupportedUndoRows.Tables tables = new UnsupportedUndoRows.Tables(false);
        final Table table = tableWith("NUMBER", OracleTypes.NUMBER, 10);
        final UnsupportedUndoRows.Definition definition = tables.of(TableId.parse(TABLE.toString()), table);
        assertThat(tables.of(TableId.parse(TABLE.toString()), table)).isSameAs(definition);
        assertThat(definition.resolvable()).isTrue();
        // A schema change replaces the table
        final UnsupportedUndoRows.Definition changed = tables.of(TABLE, tableWith("CLOB", OracleTypes.CLOB, 0));
        assertThat(changed.resolvable()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoOfTableChangedDuringTransaction() throws Exception {
        final UnsupportedUndoRows.Tables tables = new UnsupportedUndoRows.Tables(false);
        final Table ordinary = tableWith("NUMBER", OracleTypes.NUMBER, 10);
        final Table withLob = tableWith("CLOB", OracleTypes.CLOB, 0);
        // A row of the table is noted while it has a LOB column, before or after the undo of the change
        for (List<Table> definitions : List.of(List.of(ordinary, withLob), List.of(withLob, ordinary))) {
            final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
            final Transaction transaction = transaction("ddl" + transactions++);
            final LogMinerEvent update = event(EventType.UPDATE, 0, ROW_1, "1");
            addEvent(cache, transaction, update);
            for (Table table : definitions) {
                final String rowId = table == ordinary ? ROW_1 : ROW_2;
                note(transaction, event(EventType.UNSUPPORTED, 1, rowId, "2"), tables.of(TABLE, table));
            }
            assertThat(events(cache, transaction)).containsExactly(update);
        }
    }

    @Test
    @FixFor("debezium/dbz#3359")
    public void testUnsupportedUndoIsNotResolvedForTransactionWithTooManyRows() throws Exception {
        final String[] rowIds = rowIds(UnsupportedUndoRows.MAX_ROWS + 1);
        final LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class, Mockito.withSettings().stubOnly());
        final int[] next = { 0 };
        Mockito.when(row.getRowId()).thenAnswer(invocation -> rowIds[next[0]]);
        Mockito.when(row.isRollbackFlag()).thenReturn(true);
        final UnsupportedUndoRows.Definition definition = new UnsupportedUndoRows.Tables(false).of(TABLE, tableWith("NUMBER", OracleTypes.NUMBER, 10));

        for (int count : new int[]{ UnsupportedUndoRows.MAX_ROWS, rowIds.length }) {
            unsupportedUndoRowsLog.clear();
            final LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
            final Transaction transaction = transaction("many" + transactions++);
            final LogMinerEvent update = event(EventType.UPDATE, 0, rowIds[0], "1");
            addEvent(cache, transaction, update);
            for (next[0] = 0; next[0] < count; next[0]++) {
                transaction.getUnsupportedUndoRows().add(row, definition, 1);
            }
            if (count > UnsupportedUndoRows.MAX_ROWS) {
                // The rows noted so far are dropped, so the change of the first row is not left out
                assertThat(events(cache, transaction)).containsExactly(update);
                // Once there were too many, the rows are not noted again, also after the transaction is read again
                transaction.getUnsupportedUndoRows().clear();
                next[0] = 0;
                transaction.getUnsupportedUndoRows().add(row, definition, 1);
                assertThat(events(cache, transaction)).containsExactly(update);
                assertThat(unsupportedUndoRowsLog.countOccurrences("too many to keep track of")).isEqualTo(1);
            }
            else {
                assertThat(events(cache, transaction)).isEmpty();
                assertThat(unsupportedUndoRowsLog.countOccurrences("too many to keep track of")).isZero();
            }
        }
    }

    private static final String ROW_1 = "AABVajAAGAAB7IDAAA";
    private static final String ROW_2 = "AABVajAAGAAB7IDAAB";
    private static final String ROW_3 = "AABVajAAGAAB7IDAAC";

    private final LogInterceptor unsupportedUndoRowsLog = new LogInterceptor(UnsupportedUndoRows.class);

    private boolean isUnresolvedWarned() {
        return unsupportedUndoRowsLog.containsWarnMessage("Manual investigation is required");
    }

    private static boolean isResolvable(String type, int jdbcType, int length, boolean extendedStrings) {
        return UnsupportedUndoRows.isResolvable(tableWith(type, jdbcType, length), extendedStrings);
    }

    private static Table tableWith(String type, int jdbcType, int length) {
        return Table.editor().tableId(TABLE)
                .addColumn(Column.editor().name("ID").type("NUMBER").jdbcType(OracleTypes.NUMBER).create())
                .addColumn(Column.editor().name("DATA").type(type).jdbcType(jdbcType).length(length).create())
                .create();
    }

    private void assertAllKept(LogMinerEvent... rows) throws InterruptedException {
        unsupportedUndoRowsLog.clear();
        assertThat(mined(rows)).containsExactly(Arrays.stream(rows).filter(row -> row.getEventType() != EventType.UNSUPPORTED).toArray(LogMinerEvent[]::new));
        assertThat(isUnresolvedWarned()).isTrue();
    }

    private LogMinerEvent[] mined(LogMinerEvent... rows) throws InterruptedException {
        return mined(cacheProvider.getTransactionCache(), transaction("tx" + transactions++), rows);
    }

    private int transactions;

    /**
     * Handles the rows as the streaming source does, which does not store the {@code UNSUPPORTED} ones.
     */
    private LogMinerEvent[] mined(LogMinerTransactionCache cache, Transaction transaction, LogMinerEvent... rows) throws InterruptedException {
        for (LogMinerEvent row : rows) {
            if (row.getEventType() == EventType.UNSUPPORTED) {
                note(transaction, row);
            }
            else {
                addEvent(cache, transaction, row);
            }
        }
        return events(cache, transaction);
    }

    private final UnsupportedUndoRows.Tables tableDefinitions = new UnsupportedUndoRows.Tables(false);

    private void note(Transaction transaction, LogMinerEvent event) {
        note(transaction, event, tableDefinitions.of(event.getTableId(), tableWith("VARCHAR2", OracleTypes.VARCHAR, 4000)));
    }

    private static void note(Transaction transaction, LogMinerEvent event, UnsupportedUndoRows.Definition definition) {
        final LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class, Mockito.withSettings().stubOnly());
        Mockito.when(row.getRowId()).thenReturn(event.getRowIdAsString());
        Mockito.when(row.getTableId()).thenReturn(event.getTableId());
        Mockito.when(row.isRollbackFlag()).thenReturn(event.isRollbackFlag());
        transaction.getUnsupportedUndoRows().add(row, definition, transaction.getNumberOfEvents());
    }

    private LogMinerEvent event(EventType eventType, int rollback, String rowId, String rsId) {
        return event(eventType, rollback, rowId, rsId, TABLE);
    }

    private LogMinerEvent event(EventType eventType, int rollback, String rowId, String rsId, TableId tableId) {
        // An INTERNAL row that an undo reads has a sequence above one; one with a sequence of one is bookkeeping
        return event(eventType, rollback, rowId, rsId, tableId, eventType == EventType.INTERNAL ? 2L : 1L);
    }

    private LogMinerEvent event(EventType eventType, int rollback, String rowId, String rsId, long transactionSequence) {
        return event(eventType, rollback, rowId, rsId, TABLE, transactionSequence);
    }

    private LogMinerEvent event(EventType eventType, int rollback, String rowId, String rsId, TableId tableId, long transactionSequence) {
        // Stored as the buffer stores every mined row, see debezium/dbz#2943
        return LogMinerRedoEvent.of(eventType, Scn.ONE, tableId, rowId, rsId, CHANGE_TIME, "TABLE", "USERS", "redo", 0, null,
                transactionSequence, 0L, 0L, 1, rollback == 1);
    }

    private LogMinerEvent[] cache(LogMinerEvent[] events) throws InterruptedException {
        LogMinerTransactionCache cache = cacheProvider.getTransactionCache();
        Transaction transaction = transaction("1");
        for (LogMinerEvent event : events) {
            addEvent(cache, transaction, event);
        }
        return events(cache, transaction);
    }

    /**
     * @return the given number of distinct row ids
     */
    private static String[] rowIds(int count) {
        final String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        final String[] rowIds = new String[count];
        for (int i = 0; i < count; i++) {
            rowIds[i] = "CCCCCCCCCCCCCCC" + alphabet.charAt(i / 4096) + alphabet.charAt(i / 64 % 64) + alphabet.charAt(i % 64);
        }
        return rowIds;
    }

    private Transaction transaction(String transactionId) {
        Transaction transaction = new Transaction(transactionId, Scn.ONE, CHANGE_TIME, "userName", 1, "clientId");
        cacheProvider.getTransactionCache().addTransaction(transaction);
        return transaction;
    }

    private void addEvent(LogMinerTransactionCache cache, Transaction transaction, LogMinerEvent event) {
        cache.addTransactionEvent(transaction, transaction.getNextEventId(), event);
    }

    private LogMinerEvent[] events(LogMinerTransactionCache cache, Transaction transaction) throws InterruptedException {
        List<LogMinerEvent> result = new ArrayList<>(transaction.getNumberOfEvents());
        cache.forEachEventFiltered(transaction, transaction.getUnsupportedUndoRows().filter(transaction.getTransactionId(), cache.getEventFormat(transaction),
                PartialRollbackFilter.forTransaction(cache, transaction, isLobMined(cache, transaction))), result::add);
        return result.toArray(new LogMinerEvent[result.size()]);
    }

    /**
     * @return the events that carry changes, without the {@code INTERNAL} rows and the unnamed operation 118, which are
     *         never dispatched
     */
    private static LogMinerEvent[] changes(LogMinerEvent[] events) {
        return Arrays.stream(events)
                .filter(event -> event.getEventType() != EventType.INTERNAL && event.getEventType() != EventType.UNNAMED_OPCODE_118)
                .toArray(LogMinerEvent[]::new);
    }

    /**
     * LOB, XML and extended string rows are only mined, and so only stored, when LOB columns are mined.
     */
    private static boolean isLobMined(LogMinerTransactionCache cache, Transaction transaction) {
        final OracleEventFormat format = cache.getEventFormat(transaction);
        for (int id = 0; format != null && id < format.count(); id++) {
            switch (format.eventType(id)) {
                case SELECT_LOB_LOCATOR, LOB_WRITE, LOB_TRIM, LOB_ERASE, XML_BEGIN, XML_WRITE, XML_END,
                        EXTENDED_STRING_BEGIN, EXTENDED_STRING_WRITE, EXTENDED_STRING_END -> {
                    return true;
                }
                default -> {
                }
            }
        }
        return false;
    }

    protected abstract CacheProvider getCacheProvider();
}
