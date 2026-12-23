/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.SchemaChangeEvent.SchemaChangeEventType;

public class BinlogCreateTableLikeSchemaResolutionTest {

    private TableId extractViaPattern(String sql, String currentDatabase) {
        TableId[] tables = BinlogStreamingChangeEventSource.extractLikeTables(sql, currentDatabase);
        return tables == null ? null : tables[1];
    }

    private TableId extractNewTable(String sql, String currentDatabase) {
        TableId[] tables = BinlogStreamingChangeEventSource.extractLikeTables(sql, currentDatabase);
        return tables == null ? null : tables[0];
    }

    @Test
    public void shouldExtractSimpleLikeReference() {
        TableId ref = extractViaPattern("CREATE TABLE new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldExtractBacktickQuotedReference() {
        TableId ref = extractViaPattern("CREATE TABLE `new_shard` LIKE `template_table`", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldExtractCrossDatabaseReference() {
        TableId ref = extractViaPattern("CREATE TABLE `db1`.`new_shard` LIKE `db2`.`template_table`", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldExtractCrossDatabaseReferenceWithoutBackticks() {
        TableId ref = extractViaPattern("CREATE TABLE db1.new_shard LIKE db2.template_table", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldExtractIfNotExistsLikeReference() {
        TableId ref = extractViaPattern("CREATE TABLE IF NOT EXISTS new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldBeCaseInsensitive() {
        TableId ref = extractViaPattern("create table new_shard like template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldHandleLeadingSqlComment() {
        TableId ref = extractViaPattern("/* Test Mock */ CREATE TABLE new_shard LIKE template_table", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldHandleTrailingSqlComment() {
        TableId ref = extractViaPattern("CREATE TABLE new_shard LIKE template_table;", "test_db");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("test_db");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldReturnNullForNonLikeDdl() {
        assertThat(extractViaPattern("CREATE TABLE t(id INT PRIMARY KEY)", "test_db")).isNull();
        assertThat(extractViaPattern("ALTER TABLE t ADD COLUMN c INT", "test_db")).isNull();
        assertThat(extractViaPattern("DROP TABLE t", "test_db")).isNull();
        assertThat(extractViaPattern("INSERT INTO t VALUES (1)", "test_db")).isNull();
    }

    @Test
    public void shouldReturnNullForCreateTableAsSelect() {
        assertThat(extractViaPattern(
                "CREATE TABLE new_table AS SELECT * FROM old_table", "test_db")).isNull();
    }

    @Test
    public void shouldExtraWithMixedQuoting() {
        TableId ref = extractViaPattern("CREATE TABLE `db1`.new_shard LIKE `db2`.template_table", "db1");
        assertThat(ref).isNotNull();
        assertThat(ref.catalog()).isEqualTo("db2");
        assertThat(ref.table()).isEqualTo("template_table");
    }

    @Test
    public void shouldExtraNewTableAndDatabase() {
        TableId newTable = extractNewTable("CREATE TABLE `db1`.new_shard LIKE `db2`.template_table", "db1");
        assertThat(newTable).isNotNull();
        assertThat(newTable.catalog()).isEqualTo("db1");
        assertThat(newTable.table()).isEqualTo("new_shard");
    }

    @Test
    public void shouldFallBackToCurrentDatabaseForUnqualifiedNewTable() {
        TableId newTable = extractNewTable("CREATE TABLE new_shard LIKE template_table", "db1");
        assertThat(newTable).isNotNull();
        assertThat(newTable.catalog()).isEqualTo("db1");
        assertThat(newTable.table()).isEqualTo("new_shard");
    }

    @Test
    public void shouldExtraIdentifiersContainingDollarSign() {
        TableId[] tables = BinlogStreamingChangeEventSource.extractLikeTables(
                "CREATE TABLE new_shard$2 LIKE template$table", "test_db");
        assertThat(tables).isNotNull();
        assertThat(tables[0].table()).isEqualTo("new_shard$2");
        assertThat(tables[1].table()).isEqualTo("template$table");
    }

    @Test
    @FixFor("debezium/dbz#3375")
    public void shouldTreatEmptyAndSingleDatabaseEventAsNoTableChanges() {
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(List.of())).isTrue();
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(schemaChangeEvent(SchemaChangeEventType.DATABASE)))).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3375")
    public void shouldNotTreatTableEventsOrMultiEventBatchesAsNoTableChanges() {
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(schemaChangeEvent(SchemaChangeEventType.CREATE)))).isFalse();
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(schemaChangeEvent(SchemaChangeEventType.ALTER)))).isFalse();
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(schemaChangeEvent(SchemaChangeEventType.DROP)))).isFalse();
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(schemaChangeEvent(SchemaChangeEventType.TRUNCATE)))).isFalse();
        assertThat(BinlogStreamingChangeEventSource.hasNoTableChanges(
                List.of(
                        schemaChangeEvent(SchemaChangeEventType.DATABASE),
                        schemaChangeEvent(SchemaChangeEventType.CREATE))))
                .isFalse();
    }

    private static SchemaChangeEvent schemaChangeEvent(SchemaChangeEventType type) {
        Partition partition = Map::of;
        OffsetContext offsetContext = Mockito.mock(OffsetContext.class);
        Mockito.when(offsetContext.getOffset()).thenReturn(Map.of());
        Mockito.when(offsetContext.getSourceInfo()).thenReturn(new Struct(SchemaBuilder.struct().build()));
        return SchemaChangeEvent.of(type, partition, offsetContext, "test_db", null, "DDL", null, false);
    }

}
