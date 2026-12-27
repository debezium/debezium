/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.document.Document;
import io.debezium.document.DocumentReader;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.Attribute;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.SchemaTopicNamingStrategy;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.storage.file.history.FileSchemaHistory;

import oracle.sql.CharacterSet;

/**
 * Unit tests of the schema history position of a {@code DROP TABLE} with {@code log.mining.dropped.table.recovery}.
 */
public class OracleDroppedTableSchemaHistoryTest {

    private static final TableId TABLE_ID = new TableId("ORCLPDB1", "DEBEZIUM", "DBZ3365");

    @TempDir
    Path directory;

    private final List<OracleDatabaseSchema> schemas = new ArrayList<>();
    private OracleConnectorConfig connectorConfig;
    private Configuration configuration;
    private OraclePartition partition;
    private String tableIncludeList = "DEBEZIUM\\..*";
    private String miningStrategy = "online_catalog";
    private int objectIdCacheSize = 256;

    @AfterEach
    void after() {
        schemas.forEach(OracleDatabaseSchema::close);
    }

    @ParameterizedTest
    @ValueSource(strings = { "logminer", "logminer_unbuffered" })
    @FixFor("debezium/dbz#3365")
    public void shouldRecordDropWithScnOfDropWhenRecoveryIsEnabled(String adapter) throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, true);
        final SchemaChangeEvent drop = event(SchemaChangeEvent.SchemaChangeEventType.DROP, table(1), 100, 200L);
        final Map<String, ?> offset = Map.copyOf(drop.getOffset());

        schema.applySchemaChange(drop);

        assertThat(recordedPosition(0).getString("scn")).isEqualTo("200");
        assertThat(recordedPosition(0).getString("commit_scn")).isEqualTo(offset.get("commit_scn"));
        assertThat(drop.getOffset()).isEqualTo(offset);
        assertThat(drop.getOffset().get("scn")).isEqualTo("100");
    }

    @ParameterizedTest
    @CsvSource({ "logminer,false", "logminer_unbuffered,false", "olr,true" })
    @FixFor("debezium/dbz#3365")
    public void shouldRecordDropWithOffsetWhenRecoveryDoesNotApply(String adapter, boolean recovery) throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, recovery);

        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.DROP, table(1), 100, 200L));

        assertThat(recordedPosition(0).getString("scn")).isEqualTo("100");
    }

    @ParameterizedTest
    @CsvSource(value = { "null", "100", "50" }, nullValues = "null")
    @FixFor("debezium/dbz#3365")
    public void shouldRecordDropWithOffsetWhenScnOfDropIsNotNewer(Long eventScn) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);

        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.DROP, table(1), 100, eventScn));

        assertThat(recordedPosition(0).getString("scn")).isEqualTo("100");
    }

    @ParameterizedTest
    @ValueSource(strings = { "CREATE", "ALTER", "RENAME", "TRUNCATE" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotChangePositionOfOtherSchemaChanges(String change) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        final OracleOffsetContext offset = offsetContext(100, 200L);
        final Table table = table(1);
        final SchemaChangeEvent event = switch (change) {
            case "CREATE" -> SchemaChangeEvent.ofCreate(partition, offset, "ORCLPDB1", "DEBEZIUM", change, table, false);
            case "ALTER" -> SchemaChangeEvent.ofAlter(partition, offset, "ORCLPDB1", "DEBEZIUM", change, table);
            case "RENAME" -> SchemaChangeEvent.ofRename(partition, offset, "ORCLPDB1", "DEBEZIUM", change, table,
                    new TableId("ORCLPDB1", "DEBEZIUM", "DBZ3365_OLD"));
            default -> SchemaChangeEvent.ofTruncate(partition, offset, "ORCLPDB1", "DEBEZIUM", change, table);
        };

        schema.applySchemaChange(event);

        assertThat(recordedPosition(0).getString("scn")).isEqualTo("100");
    }

    @ParameterizedTest
    @CsvSource({
            "true,100,true",
            "true,199,true",
            "true,200,false",
            "true,300,false",
            "false,100,false"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldKeepDroppedTableOnRecoveryOnlyBeforeScnOfDrop(boolean recovery, long restartScn, boolean known) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", recovery);
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(1), 50, 60L));
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.DROP, table(1), 100, 200L));

        final OracleDatabaseSchema recovered = recover(recovery, restartScn);

        assertThat(recovered.tableFor(TABLE_ID) != null).isEqualTo(known);
        assertThat(recovered.getTableIdByObjectId(1L, null)).isEqualTo(known ? TABLE_ID : null);
    }

    @ParameterizedTest
    @ValueSource(longs = { 100, 200, 300 })
    @FixFor("debezium/dbz#3365")
    public void shouldRecoverTableCreatedAgainWithSameName(long restartScn) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(1), 50, 60L));
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.DROP, table(1), 100, 200L));
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(2), 100, 250L));

        final OracleDatabaseSchema recovered = recover(true, restartScn);

        assertThat(recovered.getTableIdByObjectId(2L, null)).isEqualTo(TABLE_ID);
        assertThat(recovered.getTableIdByObjectId(1L, null)).isNull();
    }

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            // adapter, commit SCN of the offsets at the restart, table known after the recovery
            "logminer_unbuffered,150:1:0b000b00,true",
            "logminer_unbuffered,200:1:0b000b00,true",
            "logminer_unbuffered,210:1:0b000b00,false",
            "logminer_unbuffered,210:1:0a000a00,false",
            "logminer_unbuffered,300:1:0b000b00,false",
            // only the redo thread of the drop counts
            "logminer_unbuffered,'150:1:0b000b00,300:2:0c000c00',true",
            "logminer_unbuffered,null,true",
            "logminer,300:1:0b000b00,false"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldDropTableOnRecoveryWhenUnbufferedAdapterDoesNotReadDropAgain(String adapter, String commitScn, boolean known)
            throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, true);
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(1), 50, 60L));
        // The DROP TABLE has SCN 200 and its transaction commits at SCN 210, the oldest open transaction starts at SCN 100
        final OracleOffsetContext drop = offsetContext(100, 200L, "210:1:0a000a00");
        drop.setTransactionId("0a000a00");
        drop.setRedoThread(1);
        schema.applySchemaChange(SchemaChangeEvent.of(SchemaChangeEvent.SchemaChangeEventType.DROP, partition, drop,
                "ORCLPDB1", "DEBEZIUM", "DROP TABLE DBZ3365", table(1), false));

        final OracleDatabaseSchema recovered = recover(adapter, true, offsetContext(100, null, commitScn));

        assertThat(recovered.tableFor(TABLE_ID) != null).isEqualTo(known);
    }

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            // adapter, recovery at the restart, commit SCN of the offsets, table known after the recovery
            "logminer,false,210:1:0b000b00,false",
            "logminer,false,200:1:0b000b00,true",
            "logminer,false,150:1:0b000b00,true",
            "logminer,false,null,true",
            "logminer,true,300:1:0b000b00,false",
            "logminer_unbuffered,false,210:1:0a000a00,false",
            "logminer_unbuffered,false,150:1:0b000b00,true"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldApplyShiftedDropAfterRecoveryIsDisabled(String adapter, boolean recovery, String commitScn, boolean known)
            throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, true);
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(1), 50, 60L));
        final OracleOffsetContext drop = offsetContext(100, 200L, "90:1:0d000d00");
        drop.setTransactionId("0a000a00");
        drop.setRedoThread(1);
        if (adapter.equals("logminer_unbuffered")) {
            drop.getCommitScn().recordCheckpoint(commitRow(210, "0a000a00"));
        }
        schema.applySchemaChange(SchemaChangeEvent.of(SchemaChangeEvent.SchemaChangeEventType.DROP, partition, drop,
                "ORCLPDB1", "DEBEZIUM", "DROP TABLE DBZ3365", table(1), false));

        final OracleDatabaseSchema recovered = recover(adapter, recovery, offsetContext(100, null, commitScn));

        assertThat(recovered.tableFor(TABLE_ID) != null).isEqualTo(known);
    }

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            // transaction and sequence of the offsets at the restart, table known after the recovery
            "0a000a00,1,false",
            "0a000a00,2,false",
            "0a000a00,0,true",
            "0a000a00,null,true",
            "0b000b00,1,true"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldDropTableOnRecoveryWhenOffsetsAreAtTheDropInItsTransaction(String transactionId, Long sequence, boolean known)
            throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table(1), 50, 60L));
        final OracleOffsetContext drop = offsetContext(100, 200L, "90:1:0d000d00");
        drop.setTransactionId("0a000a00");
        drop.setTransactionSequence(1L);
        schema.applySchemaChange(SchemaChangeEvent.of(SchemaChangeEvent.SchemaChangeEventType.DROP, partition, drop,
                "ORCLPDB1", "DEBEZIUM", "DROP TABLE DBZ3365", table(1), false));
        final OracleOffsetContext offset = offsetContext(100, null, "90:1:0d000d00");
        offset.setTransactionId(transactionId);
        offset.setTransactionSequence(sequence);

        final OracleDatabaseSchema recovered = recover("logminer", true, offset);

        assertThat(recovered.tableFor(TABLE_ID) != null).isEqualTo(known);
    }

    @ParameterizedTest
    @CsvSource(value = { "null", "2" }, nullValues = "null")
    @FixFor("debezium/dbz#3365")
    public void shouldNotMoveDropOfTableWithoutItsObjectId(Long recordedObjectId) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        final TableEditor editor = table(1).edit();
        editor.removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID);
        if (recordedObjectId != null) {
            editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(recordedObjectId).create());
        }
        schema.getTables().overwriteTable(editor.create());

        emit(schema, "DROP TABLE DEBEZIUM.DBZ3365 PURGE");

        assertThat(recordedPosition(0).getString("scn")).isEqualTo("100");
        assertThat(recordedPosition(0).getBoolean(OracleDatabaseSchema.DROP_SCN_POSITION_KEY, false)).isFalse();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            // recovery, statement
            "false | ALTER TABLE DEBEZIUM.DBZ3365 ADD (D NUMBER)",
            "false | ALTER TABLE DEBEZIUM.DBZ3365 SET UNUSED (ID)",
            "true  | ALTER TABLE DEBEZIUM.DBZ3365 SET UNUSED (ID)",
            "true  | ALTER TABLE DEBEZIUM.DBZ3365 ADD (C NUMBER, V NUMBER AS (C+1))"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldKeepUnknownColumnOrderThroughRestart(boolean recovery, String ddl) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", recovery, true);
        final Table known = table(1).edit().addAttribute(OracleDatabaseSchema.columnOrderAttribute(true)).create();
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, known, 50, 60L));

        emit(schema, ddl);

        assertThat(columnOrder(schema)).isEqualTo("UNKNOWN");
        assertThat(columnOrder(recover(true, 100))).isEqualTo("UNKNOWN");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "ALTER TABLE DEBEZIUM.DBZ3365 DROP COLUMN ID                  | true",
            "alter table t rename column a to b                           | true",
            "ALTER TABLE \"DEBEZIUM\".\"T\" ADD (D NUMBER)                  | true",
            "ALTER TABLE \"DEBEZIUM\".\"T\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS | false",
            "ALTER TABLE t DROP SUPPLEMENTAL LOG DATA (ALL) COLUMNS        | false",
            "DROP TABLE t                                                  | false"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldDetectStatementThatMayChangeColumns(String ddl, boolean mayChange) {
        assertThat(OracleSchemaChangeEventEmitter.mayChangeColumns(ddl)).isEqualTo(mayChange);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "MDSYS.SDO_GEOMETRY | UNKNOWN",
            "SDO_GEOMETRY       | UNKNOWN",
            "LONG               | UNKNOWN",
            "ROWID              | UNKNOWN",
            "UROWID             | UNKNOWN",
            "UROWID(100)        | UNKNOWN",
            "NCHAR(10)          | MATCHES",
            "NVARCHAR2(10)      | MATCHES",
            "RAW(10)            | MATCHES",
            "TIMESTAMP(6) WITH TIME ZONE | UNKNOWN",
            "TIMESTAMP(6) WITH LOCAL TIME ZONE | UNKNOWN",
            "INTERVAL DAY(2) TO SECOND(6) | MATCHES"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldRecordColumnOrderByDataType(String dataType, String columnOrder) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);

        emit(schema, "CREATE TABLE DEBEZIUM.DBZ3365 (ID NUMBER(9), X " + dataType + ", NAME VARCHAR2(20))");

        assertThat(columnOrder(schema)).isEqualTo(columnOrder);
    }

    private static LogMinerEventRow commitRow(long scn, String transactionId) {
        final LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getThread()).thenReturn(1);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        return row;
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "ALTER TABLE t SET UNUSED (a)                            | true",
            "alter table t set unused column a                       | true",
            "ALTER TABLE t DROP UNUSED COLUMNS                       | true",
            "ALTER TABLE t DROP COLUMN a                             | true",
            "ALTER TABLE t DROP (a, b)                               | true",
            "ALTER TABLE t MODIFY (a INVISIBLE)                      | true",
            "ALTER TABLE t MODIFY a VISIBLE                          | true",
            "ALTER TABLE t ADD (d NUMBER DEFAULT 1 NOT NULL)         | true",
            "ALTER TABLE t ADD (v AS (a + 1))                        | true",
            "/* x */ ALTER TABLE t ADD v NUMBER GENERATED ALWAYS AS (a) | true",
            "ALTER TABLE t ROW ARCHIVAL                              | true",
            "ALTER TABLE t ADD (d NUMBER(9,0))                       | false",
            "ALTER TABLE t MODIFY (a VARCHAR2(100))                  | false",
            "ALTER TABLE t RENAME COLUMN a TO default_value          | false",
            "ALTER TABLE t DROP CONSTRAINT c                         | false",
            "ALTER TABLE t ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS   | false",
            "CREATE TABLE t (a NUMBER DEFAULT 1)                     | false",
            "DROP TABLE t PURGE                                      | false"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldDetectAlterThatMayChangeColumnOrder(String ddl, boolean mayChange) {
        assertThat(OracleSchemaChangeEventEmitter.mayChangeColumnOrder(ddl)).isEqualTo(mayChange);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER DEFAULT 1)            | MATCHES",
            "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER INVISIBLE, B NUMBER)  | UNKNOWN",
            "CREATE TABLE DBZ3365 (ID NUMBER, A AS (ID + 1), B NUMBER)       | UNKNOWN",
            "CREATE TABLE DBZ3365 (ID NUMBER, A SDO_GEOMETRY, B NUMBER)      | UNKNOWN"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldRecordColumnOrderOfCreatedTable(String ddl, String columnOrder) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);

        emit(schema, ddl);

        assertThat(columnOrder(schema)).isEqualTo(columnOrder);
        assertThat(columnOrder(recover(true, 300))).isEqualTo(columnOrder);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "ALTER TABLE DBZ3365 ADD (C NUMBER)          | MATCHES",
            "ALTER TABLE DBZ3365 MODIFY (A NUMBER(12,0)) | MATCHES",
            "ALTER TABLE DBZ3365 SET UNUSED (A)          | UNKNOWN",
            "ALTER TABLE DBZ3365 ADD (C NUMBER DEFAULT 1) | UNKNOWN",
            "ALTER TABLE DBZ3365 DROP COLUMN A           | UNKNOWN"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldKeepColumnOrderThroughAlterAndRestart(String ddl, String columnOrder) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER, B NUMBER)");

        emit(schema, ddl);
        assertThat(columnOrder(schema)).isEqualTo(columnOrder);

        // once unknown, a later statement does not make it known again
        emit(schema, "ALTER TABLE DBZ3365 ADD (Z NUMBER)");
        assertThat(columnOrder(schema)).isEqualTo(columnOrder);
        assertThat(columnOrder(recover(true, 300))).isEqualTo(columnOrder);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdToNewNameOnceRenameIsRead() throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER)");
        // the lookup is cached for the old name
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(TABLE_ID);

        emit(schema, "ALTER TABLE DBZ3365 RENAME TO DBZ3365_NEW");

        final TableId renamed = new TableId("ORCLPDB1", "DEBEZIUM", "DBZ3365_NEW");
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(renamed);
        assertThat(schema.isColumnOrderKnown(renamed)).isTrue();
    }

    /** An object id is only looked up among the captured tables, so the table is found once it has a captured name */
    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdOfNotCapturedTableOnlyOnceRenameToCapturedNameIsRead() throws Exception {
        tableIncludeList = "DEBEZIUM\\.DBZ3365_NEW";
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.getTables().overwriteTable(table(1).edit().addAttribute(OracleDatabaseSchema.columnOrderAttribute(true)).create());
        assertThat(schema.getTableIdByObjectId(1L, null)).isNull();

        emit(schema, "ALTER TABLE DBZ3365 RENAME TO DBZ3365_NEW");

        final TableId renamed = new TableId("ORCLPDB1", "DEBEZIUM", "DBZ3365_NEW");
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(renamed);
        assertThat(schema.isColumnOrderKnown(renamed)).isTrue();
    }

    /** LogMiner reports the statements on partitions with the object id of the table */
    @ParameterizedTest
    @ValueSource(strings = { "ADD PARTITION P3 VALUES LESS THAN (300)", "TRUNCATE PARTITION P1", "DROP PARTITION P1" })
    @FixFor("debezium/dbz#3365")
    public void shouldKeepObjectIdOfTableAfterStatementOnPartition(String statement) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER) PARTITION BY RANGE (ID) "
                + "(PARTITION P1 VALUES LESS THAN (100), PARTITION P2 VALUES LESS THAN (200))");

        emit(schema, "ALTER TABLE DBZ3365 " + statement);

        assertThat(schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).asLong()).isEqualTo(1L);
        assertThat(schema.isColumnOrderKnown(TABLE_ID)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = { "logminer", "logminer_unbuffered" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecordColumnOrderWhenRecoveryIsNotEnabled(String adapter) throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, false);

        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER INVISIBLE)");
        emit(schema, "ALTER TABLE DBZ3365 SET UNUSED (A)");

        assertThat(schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER)).isNull();
        assertThat(Files.readString(directory.resolve("history"))).contains("SET UNUSED").doesNotContain("COLUMN_ORDER");
    }

    @ParameterizedTest
    @ValueSource(strings = { "logminer", "logminer_unbuffered" })
    @FixFor("debezium/dbz#3365")
    public void shouldKeepIncarnationOfObjectIdThroughRestartAndRecordCurrentOneWithDdl(String adapter) throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, true);
        schema.setDatabaseIncarnation("100:2026-01-01 10:00:00", null);
        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER)");

        final OracleDatabaseSchema recovered = recover(adapter, true, offsetContext(300, null));
        assertThat(incarnation(recovered)).isEqualTo("100:2026-01-01 10:00:00");

        recovered.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        emit(recovered, "ALTER TABLE DBZ3365 ADD (C NUMBER)");
        assertThat(incarnation(recovered)).isEqualTo("200:2026-01-02 10:00:00");
        assertThat(incarnation(recover(adapter, true, offsetContext(300, null)))).isEqualTo("200:2026-01-02 10:00:00");
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecordIncarnationThatIsNotKnown() throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.setDatabaseIncarnation("100:2026-01-01 10:00:00", null);
        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER)");

        schema.setDatabaseIncarnation(null, null);
        emit(schema, "ALTER TABLE DBZ3365 ADD (C NUMBER)");

        assertThat(schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION)).isNull();
        assertThat(recover(true, 300).tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION))
                .isNull();
    }

    /** After RESETLOGS a new table can get the object id of a table that was lost and is still in the history */
    @ParameterizedTest
    @CsvSource({ "DBZ_A,DBZ_B,true", "DBZ_A,DBZ_B,false", "DBZ_B,DBZ_A,true", "DBZ_B,DBZ_A,false" })
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdToTableOfCurrentIncarnation(String lost, String current, boolean lostFirst) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        final Table lostTable = tableOfIncarnation(lost, "100:2026-01-01 10:00:00");
        final Table currentTable = tableOfIncarnation(current, "200:2026-01-02 10:00:00");
        for (Table table : lostFirst ? List.of(lostTable, currentTable) : List.of(currentTable, lostTable)) {
            schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE, table, 50, 60L));
        }

        final OracleDatabaseSchema recovered = recover(true, 300);
        // looked up before the incarnation is known, the result must not be kept
        recovered.getTableIdByObjectId(1L, null);
        recovered.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        assertThat(recovered.getTableIdByObjectId(1L, null)).isEqualTo(currentTable.id());

        // marking the lost table does not make it the table of the object id, now or after a restart
        recovered.recordUnknownColumnOrder(partition, offsetContext(300, null), lostTable.id());
        assertThat(recovered.getTableIdByObjectId(1L, null)).isEqualTo(currentTable.id());
        final OracleDatabaseSchema restarted = recover(true, 300);
        restarted.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        assertThat(restarted.getTableIdByObjectId(1L, null)).isEqualTo(currentTable.id());

        // nor does registering it while streaming
        restarted.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.ALTER, lostTable, 300, 310L));
        assertThat(restarted.getTableIdByObjectId(1L, null)).isEqualTo(currentTable.id());
    }

    @ParameterizedTest
    @CsvSource({ "DBZ_A,DBZ_B", "DBZ_B,DBZ_A" })
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdToTableOfCurrentIncarnationOnceItLeftTheCache(String lost, String current) throws Exception {
        objectIdCacheSize = 1;
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        schema.getTables().overwriteTable(tableOfIncarnation(current, "200:2026-01-02 10:00:00"));
        schema.getTables().overwriteTable(tableOfIncarnation(lost, "100:2026-01-01 10:00:00"));
        schema.getTables().overwriteTable(table(2));
        final TableId currentId = new TableId("ORCLPDB1", "DEBEZIUM", current);

        for (int round = 0; round < 2; round++) {
            assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(currentId);
            // the only entry of the cache is taken by another object id
            assertThat(schema.getTableIdByObjectId(2L, null)).isEqualTo(TABLE_ID);
        }
    }

    @ParameterizedTest
    @CsvSource({ "DBZ_A,DBZ_B", "DBZ_B,DBZ_A" })
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdWithDataObjectIdToTableOfCurrentIncarnation(String lost, String current) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", true);
        schema.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        for (Table table : List.of(tableOfIncarnation(lost, "100:2026-01-01 10:00:00"),
                tableOfIncarnation(current, "200:2026-01-02 10:00:00"))) {
            schema.getTables().overwriteTable(table.edit()
                    .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_DATA_OBJECT_ID).value(5L).create())
                    .create());
        }

        assertThat(schema.getTableIdByObjectId(1L, 5L)).isEqualTo(new TableId("ORCLPDB1", "DEBEZIUM", current));
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldKeepCachedLookupsWhenIncarnationIsSetAgain() throws Exception {
        final OracleDatabaseSchema schema = Mockito.spy(createSchema("logminer", true));
        schema.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        schema.getTables().overwriteTable(tableOfIncarnation("DBZ_A", "200:2026-01-02 10:00:00"));
        schema.getTableIdByObjectId(1L, null);
        schema.getTableIdByObjectId(2L, null);
        Mockito.clearInvocations(schema);

        // as at a log switch
        schema.setDatabaseIncarnation("200:2026-01-02 10:00:00", null);
        schema.getTableIdByObjectId(1L, null);
        schema.getTableIdByObjectId(2L, null);

        Mockito.verify(schema, Mockito.never()).tableIds();
    }

    /** Without the recovery no incarnation is set, and the table that was registered last has the object id */
    @ParameterizedTest
    @CsvSource({ "DBZ_A,DBZ_B", "DBZ_B,DBZ_A" })
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdToLastRegisteredTableWithoutIncarnation(String first, String last) throws Exception {
        final OracleDatabaseSchema schema = createSchema("logminer", false);

        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE,
                tableOfIncarnation(first, "200:2026-01-02 10:00:00"), 50, 60L));
        schema.applySchemaChange(event(SchemaChangeEvent.SchemaChangeEventType.CREATE,
                tableOfIncarnation(last, "100:2026-01-01 10:00:00"), 50, 60L));

        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(new TableId("ORCLPDB1", "DEBEZIUM", last));
    }

    /** The lookup is cached before the rename of a table whose object id is not recorded in the current incarnation */
    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            // strategy, recovery, current incarnation, incarnation recorded with the table
            "online_catalog,true,200:2026-01-02 10:00:00,100:2026-01-01 10:00:00",
            "online_catalog,true,200:2026-01-02 10:00:00,null",
            "hybrid,true,200:2026-01-02 10:00:00,100:2026-01-01 10:00:00",
            "hybrid,true,200:2026-01-02 10:00:00,null",
            // without the recovery no incarnation is read
            "hybrid,false,null,null",
            "hybrid,false,null,100:2026-01-01 10:00:00"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldResolveObjectIdToNewNameOfRenamedTableOfAnotherIncarnation(String strategy, boolean recovery, String current,
                                                                                 String recorded)
            throws Exception {
        miningStrategy = strategy;
        final OracleDatabaseSchema schema = createSchema("logminer", recovery);
        schema.setDatabaseIncarnation(current, null);
        schema.getTables().overwriteTable((recorded == null ? table(1) : tableOfIncarnation("DBZ3365", recorded)));
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(TABLE_ID);
        // the second lookup is answered from the cache
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(TABLE_ID);

        emit(schema, "ALTER TABLE DBZ3365 RENAME TO DBZ3365_NEW");

        final TableId renamed = new TableId("ORCLPDB1", "DEBEZIUM", "DBZ3365_NEW");
        assertThat(schema.tableFor(TABLE_ID)).isNull();
        assertThat(schema.getTableIdByObjectId(1L, null)).isEqualTo(renamed);
    }

    /** The hybrid strategy records object ids without the recovery */
    @ParameterizedTest
    @ValueSource(strings = { "online_catalog", "hybrid" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecordIncarnationWhenRecoveryIsNotEnabled(String strategy) throws Exception {
        miningStrategy = strategy;
        final OracleDatabaseSchema schema = createSchema("logminer", false);
        schema.setDatabaseIncarnation("100:2026-01-01 10:00:00", null);

        emit(schema, "CREATE TABLE DBZ3365 (ID NUMBER, A NUMBER)");
        emit(schema, "ALTER TABLE DBZ3365 ADD (C NUMBER)");

        assertThat(Files.readString(directory.resolve("history"))).doesNotContain("OBJECT_ID_INCARNATION");
    }

    @ParameterizedTest
    @CsvSource({ "false,0,2", "true,0,4", "true,1,4" })
    @FixFor("debezium/dbz#3365")
    public void shouldAskCatalogForColumnOrderOnlyWhenRecoveryIsEnabled(boolean recovery, long otherColumns, int attributes) throws Exception {
        createSchema("logminer", recovery);
        final List<String> queries = new ArrayList<>();
        final OracleConnection connection = Mockito.spy(new OracleConnection(connectorConfig, false));
        Mockito.doReturn("100:2026-01-01 10:00:00").when(connection).getDatabaseIncarnation();
        Mockito.doReturn(new OracleConnection.PdbIncarnation("0:2026-01-01 10:00:00", null)).when(connection).getPdbIncarnation();
        Mockito.doAnswer(invocation -> {
            queries.add(invocation.getArgument(0));
            final ResultSet rs = Mockito.mock(ResultSet.class);
            Mockito.when(rs.next()).thenReturn(true);
            invocation.<JdbcConnection.ParameterResultSetConsumer> getArgument(2).accept(List.of(), rs);
            return connection;
        }).when(connection).prepareQuery(Mockito.anyString(), Mockito.anyList(), Mockito.any(JdbcConnection.ParameterResultSetConsumer.class));
        Mockito.doAnswer(invocation -> {
            queries.add(invocation.getArgument(0));
            return otherColumns == 0;
        }).when(connection).prepareQueryAndMap(Mockito.anyString(), Mockito.any(), Mockito.any());

        final List<Attribute> result = connection.getAttributeDetails(TABLE_ID, "TABLE").get(TABLE_ID);

        assertThat(result).hasSize(attributes);
        assertThat(queries.get(0)).isEqualTo("SELECT OBJECT_ID, DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OBJECT_NAME=? AND OWNER=? AND OBJECT_TYPE=?");
        assertThat(queries).hasSize(recovery ? 2 : 1);
        Mockito.verify(connection, Mockito.times(recovery ? 1 : 0)).getDatabaseIncarnation();
        Mockito.verify(connection, Mockito.times(recovery ? 1 : 0)).getPdbIncarnation();
        if (recovery) {
            assertThat(result.get(2).asString()).isEqualTo(otherColumns == 0 ? "MATCHES" : "UNKNOWN");
            assertThat(result.get(3).name()).isEqualTo(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION);
            assertThat(result.get(3).asString()).isEqualTo("100:2026-01-01 10:00:00/0:2026-01-01 10:00:00");

            Mockito.doReturn(null).when(connection).getPdbIncarnation();
            assertThat(connection.getAttributeDetails(TABLE_ID, "TABLE").get(TABLE_ID)).hasSize(3);
        }
    }

    @ParameterizedTest
    @CsvSource({ "1,0,", "1,1,5000" })
    @FixFor("debezium/dbz#3365")
    public void shouldReadTheIncarnationOfThePluggableDatabaseOfTheSession(int rows, int number, Long startScn) throws Exception {
        final OracleConnection.PdbIncarnation incarnation = readPdbIncarnation(rows, number, null);

        assertThat(incarnation.id()).isEqualTo(number + ":2026-01-01 10:00:00");
        assertThat(incarnation.startScn()).isEqualTo(startScn == null ? null : Scn.valueOf(startScn));
    }

    @ParameterizedTest
    @CsvSource({ "0,0", "2,0", "0,942", "0,1031", "0,41900" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotKnowTheIncarnationOfThePluggableDatabase(int rows, int error) throws Exception {
        assertThat(readPdbIncarnation(rows, 0, error == 0 ? null : new SQLException("ORA-" + error, "42000", error))).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldFailToReadTheIncarnationOfThePluggableDatabaseForAnotherError() {
        final SQLException failure = new SQLException("ORA-03113", "08000", 3113);

        assertThatThrownBy(() -> readPdbIncarnation(0, 0, failure)).isSameAs(failure);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldNotKnowTheIncarnationOfThePluggableDatabaseWithoutTheScnWhereItStarts() throws Exception {
        assertThat(readPdbIncarnation(1, 1, null, null)).isNull();
    }

    private OracleConnection.PdbIncarnation readPdbIncarnation(int rows, int number, SQLException failure) throws Exception {
        return readPdbIncarnation(rows, number, "5000", failure);
    }

    private OracleConnection.PdbIncarnation readPdbIncarnation(int rows, int number, String startScn, SQLException failure)
            throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        final AtomicInteger row = new AtomicInteger();
        Mockito.when(rs.next()).thenAnswer(invocation -> row.incrementAndGet() <= rows);
        Mockito.when(rs.getLong(1)).thenReturn((long) number);
        Mockito.when(rs.getString(2)).thenReturn("2026-01-01 10:00:00");
        Mockito.when(rs.getString(3)).thenReturn(startScn);
        final Statement statement = Mockito.mock(Statement.class);
        final List<String> queries = new ArrayList<>();
        Mockito.when(statement.executeQuery(Mockito.anyString())).thenAnswer(invocation -> {
            queries.add(invocation.getArgument(0));
            if (failure != null) {
                throw failure;
            }
            return rs;
        });
        final Connection session = Mockito.mock(Connection.class);
        Mockito.when(session.createStatement()).thenReturn(statement);
        Mockito.when(statement.getConnection()).thenReturn(session);

        try (OracleConnection connection = new OracleConnection(JdbcConfiguration.empty(), config -> session, false)) {
            return connection.getPdbIncarnation();
        }
        finally {
            // a session of the root container would get the row of the root
            assertThat(queries).hasSize(1).allMatch(query -> query.endsWith("SYS_CONTEXT('USERENV', 'CON_ID') > 1"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "logminer", "logminer_unbuffered" })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecordIncarnationWithStatementOlderThanTheIncarnationOfThePluggableDatabase(String adapter) throws Exception {
        final OracleDatabaseSchema schema = createSchema(adapter, true);
        // the statement is read at SCN 200
        schema.setDatabaseIncarnation("100:2026-01-01 10:00:00", Scn.valueOf(200));
        emit(schema, "CREATE TABLE DEBEZIUM.DBZ3365 (ID NUMBER(9,0))");
        assertThat(schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION).asString())
                .isEqualTo("100:2026-01-01 10:00:00");

        schema.setDatabaseIncarnation("100:2026-01-01 10:00:00", Scn.valueOf(201));
        emit(schema, "ALTER TABLE DEBEZIUM.DBZ3365 ADD (DATA VARCHAR2(50))");
        assertThat(schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3365")
    public void shouldReadIncarnationOnceForEachSession() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true);
        Mockito.when(rs.getString(1)).thenReturn("100:2026-01-01 10:00:00", "200:2026-01-02 10:00:00");
        final Statement statement = Mockito.mock(Statement.class);
        Mockito.when(statement.executeQuery(Mockito.anyString())).thenReturn(rs);
        final Connection session = Mockito.mock(Connection.class);
        Mockito.when(session.createStatement()).thenReturn(statement);
        Mockito.when(statement.getConnection()).thenReturn(session);

        try (OracleConnection connection = new OracleConnection(JdbcConfiguration.empty(), config -> session, false)) {
            assertThat(connection.getDatabaseIncarnation()).isEqualTo("100:2026-01-01 10:00:00");
            assertThat(connection.getDatabaseIncarnation()).isEqualTo("100:2026-01-01 10:00:00");

            connection.reconnect();
            assertThat(connection.getDatabaseIncarnation()).isEqualTo("200:2026-01-02 10:00:00");

            // a lost session that the next query replaces
            Mockito.when(session.isClosed()).thenReturn(true, false);
            Mockito.when(rs.getString(1)).thenReturn("300:2026-01-03 10:00:00");
            assertThat(connection.getDatabaseIncarnation()).isEqualTo("300:2026-01-03 10:00:00");
        }
    }

    private static Table tableOfIncarnation(String name, String incarnation) {
        return table(1).edit()
                .tableId(new TableId("ORCLPDB1", "DEBEZIUM", name))
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION).value(incarnation).create())
                .create();
    }

    private static String incarnation(OracleDatabaseSchema schema) {
        return schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION).asString();
    }

    private void emit(OracleDatabaseSchema schema, String ddl) throws InterruptedException {
        new OracleSchemaChangeEventEmitter(connectorConfig, partition, offsetContext(100, 200L), TABLE_ID, "ORCLPDB1", "DEBEZIUM",
                1L, 1L, ddl, schema, Instant.now(), Mockito.mock(AbstractOracleStreamingChangeEventSourceMetrics.class), null)
                .emitSchemaChangeEvent(schema::applySchemaChange);
    }

    private static String columnOrder(OracleDatabaseSchema schema) {
        return schema.tableFor(TABLE_ID).attributeWithName(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER).asString();
    }

    private OracleDatabaseSchema recover(boolean recovery, long scn) throws InterruptedException {
        return recover("logminer", recovery, offsetContext(scn, null));
    }

    private OracleDatabaseSchema recover(String adapter, boolean recovery, OracleOffsetContext offset) throws InterruptedException {
        // as at a restart, only one schema is running at a time
        schemas.forEach(OracleDatabaseSchema::close);
        schemas.clear();

        final OracleDatabaseSchema schema = createSchema(adapter, recovery);
        schema.recover(Offsets.of(partition, offset));
        return schema;
    }

    private Document recordedPosition(int index) throws IOException {
        final List<String> records = Files.readAllLines(directory.resolve("history"));
        return DocumentReader.defaultReader().read(records.get(index)).getDocument("position");
    }

    private SchemaChangeEvent event(SchemaChangeEvent.SchemaChangeEventType type, Table table, long offsetScn, Long eventScn) {
        return SchemaChangeEvent.of(type, partition, offsetContext(offsetScn, eventScn), "ORCLPDB1", "DEBEZIUM",
                type + " TABLE DBZ3365", table, false);
    }

    private OracleOffsetContext offsetContext(long scn, Long eventScn) {
        return offsetContext(scn, eventScn, Long.toString(scn));
    }

    private OracleOffsetContext offsetContext(long scn, Long eventScn, String commitScn) {
        final OracleOffsetContext offsetContext = OracleOffsetContext.create()
                .logicalName(connectorConfig)
                .scn(Scn.valueOf(scn))
                .commitScn(CommitScn.valueOf(commitScn))
                .snapshotPendingTransactions(Collections.emptyMap())
                .transactionContext(new TransactionContext())
                .incrementalSnapshotContext(new SignalBasedIncrementalSnapshotContext<>())
                .build();
        offsetContext.setEventScn(eventScn == null ? null : Scn.valueOf(eventScn));
        offsetContext.setRedoThread(1);
        offsetContext.tableEvent(TABLE_ID, Instant.now());
        return offsetContext;
    }

    private static Table table(long objectId) {
        return OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TABLE_ID)
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("NUMBER").create())
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create())
                .create();
    }

    @ParameterizedTest
    @CsvSource({
            "log.mining.username.include.list,false",
            "log.mining.username.exclude.list,false",
            "log.mining.clientid.include.list,false",
            "log.mining.clientid.exclude.list,false",
            "internal.log.mining.schema_changes.username.exclude.list,true"
    })
    @FixFor("debezium/dbz#3365")
    public void shouldNotRecoverDroppedTablesWhenSessionsAreFiltered(String filter, boolean recovery) {
        final OracleConnectorConfig config = new OracleConnectorConfig(Configuration.create()
                .with(OracleConnectorConfig.TOPIC_PREFIX, "server1")
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true)
                .with(filter, "SOMEONE")
                .build());

        assertThat(config.isLogMiningDroppedTableRecovery()).isEqualTo(recovery);
    }

    private OracleDatabaseSchema createSchema(String adapter, boolean recovery) {
        return createSchema(adapter, recovery, false);
    }

    private OracleDatabaseSchema createSchema(String adapter, boolean recovery, boolean skipUnparseableDdl) {
        configuration = TestHelper.defaultConfig()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, adapter)
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, recovery)
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, tableIncludeList)
                .with(OracleConnectorConfig.LOG_MINING_STRATEGY, miningStrategy)
                .with(OracleConnectorConfig.OBJECT_ID_CACHE_SIZE, objectIdCacheSize)
                .with(OracleConnectorConfig.SCHEMA_HISTORY, FileSchemaHistory.class)
                .with(SchemaHistory.SKIP_UNPARSEABLE_DDL_STATEMENTS, skipUnparseableDdl)
                .with(FileSchemaHistory.FILE_PATH, directory.resolve("history"))
                .build();
        connectorConfig = new OracleConnectorConfig(configuration);
        partition = new OraclePartition(connectorConfig.getLogicalName(), "ORCLPDB1");

        final OracleConnection connection = Mockito.mock(OracleConnection.class);
        final OracleDatabaseSettings settings = new OracleDatabaseSettings(CharacterSet.make(CharacterSet.AL32UTF8_CHARSET),
                CharacterSet.make(CharacterSet.UTF8_CHARSET), false, false);
        final OracleValueConverters converters = connectorConfig.getAdapter().getValueConverter(connectorConfig, connection, settings);
        final TopicNamingStrategy topicNamingStrategy = SchemaTopicNamingStrategy.create(connectorConfig);
        final OracleDatabaseSchema schema = new OracleDatabaseSchema(connectorConfig,
                converters,
                new OracleDefaultValueConverter(converters, connection),
                connectorConfig.schemaNameAdjuster(),
                topicNamingStrategy,
                StreamingAdapter.TableNameCaseSensitivity.INSENSITIVE,
                new CustomConverterRegistry(List.of()),
                new OracleTaskContext(configuration, connectorConfig));
        schema.initializeStorage();
        schemas.add(schema);
        return schema;
    }
}
