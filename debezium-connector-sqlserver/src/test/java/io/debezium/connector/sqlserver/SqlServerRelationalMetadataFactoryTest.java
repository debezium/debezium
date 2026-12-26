/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/**
 * Tests that {@link SqlServerRelationalMetadataFactory} chooses the column mode of a table by its database.
 */
public class SqlServerRelationalMetadataFactoryTest {

    private static final TableId CS_TABLE = new TableId("csDb", "dbo", "pair");
    private static final TableId CI_TABLE = new TableId("ciDb", "dbo", "pair");

    private static Column column(String name, int position) {
        return Column.editor().name(name).type("INT").jdbcType(Types.INTEGER).position(position).create();
    }

    private static Table pair(SqlServerRelationalMetadataFactory factory, TableId id) {
        return factory.tableEditor(id).addColumns(column("Id", 1), column("id", 2)).create();
    }

    private static SqlServerRelationalMetadataFactory factory() {
        final SqlServerRelationalMetadataFactory factory = new SqlServerRelationalMetadataFactory();
        factory.setDatabaseCollationsAtStart(List.of("csDb"), Map.of());
        return factory;
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseDefaultModeForEveryTableWhenNothingIsRegistered() {
        final SqlServerRelationalMetadataFactory factory = new SqlServerRelationalMetadataFactory();
        assertThat(factory.tableEditor(CS_TABLE).isColumnNameCaseSensitive()).isFalse();
        assertThat(pair(factory, CS_TABLE).columns()).hasSize(1);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseCaseSensitiveModeForRegisteredDatabase() {
        final Table table = pair(factory(), CS_TABLE);
        assertThat(table.id()).isEqualTo(CS_TABLE);
        assertThat(table.columns()).extracting(Column::name).containsExactly("Id", "id");
        assertThat(table.columnWithName("ID")).isNull();
        assertThat(table.columnWithName("Id").name()).isEqualTo("Id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseDefaultModeForUnregisteredDatabase() {
        final Table table = pair(factory(), CI_TABLE);
        assertThat(table.columns()).extracting(Column::name).containsExactly("id");
        assertThat(table.columnWithName("ID").name()).isEqualTo("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldMatchDatabaseNameIgnoringCase() {
        final SqlServerRelationalMetadataFactory factory = factory();
        final TableId table = new TableId("CSDB", "dbo", "pair");
        assertThat(factory.tableEditor(table).isColumnNameCaseSensitive()).isTrue();
        assertThat(pair(factory, table).columns()).hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseDefaultModeForNullCatalog() {
        final SqlServerRelationalMetadataFactory factory = factory();
        final TableId table = new TableId(null, "dbo", "pair");
        assertThat(factory.tableEditor(table).isColumnNameCaseSensitive()).isFalse();
        assertThat(pair(factory, table).columns()).hasSize(1);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseDefaultModeForEditorWithoutTable() {
        final SqlServerRelationalMetadataFactory factory = factory();
        assertThat(factory.tableEditor().tableId(CS_TABLE).addColumns(column("Id", 1), column("id", 2)).create().columns()).hasSize(1);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldUseTheSameModeForTableAndColumnEditors() {
        final SqlServerRelationalMetadataFactory factory = factory();
        for (TableId id : List.of(CS_TABLE, CI_TABLE, new TableId(null, "dbo", "t"))) {
            final boolean caseSensitive = factory.tableEditor(id).isColumnNameCaseSensitive();
            assertThat(factory.columnEditor(id).isNameCaseSensitive()).as(id.toString()).isEqualTo(caseSensitive);
            assertThat(pair(factory, id).columns().size() == 2).as(id.toString()).isEqualTo(caseSensitive);
        }
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldFailRetriablyForTableOfDatabaseWhoseCollationCouldNotBeRead() {
        final SQLException offline = new SQLException("Database 'offlineDb' cannot be opened because it is offline.");
        final SqlServerRelationalMetadataFactory factory = new SqlServerRelationalMetadataFactory();
        factory.setDatabaseCollationsAtStart(List.of("csDb"), Map.of("offlineDb", offline));

        for (TableId id : List.of(new TableId("offlineDb", "dbo", "t"), new TableId("OFFLINEDB", "dbo", "t"))) {
            assertThatThrownBy(() -> factory.tableEditor(id)).as(id.toString())
                    .isInstanceOf(RetriableException.class).hasMessageContaining(id.catalog()).hasCause(offline);
            assertThatThrownBy(() -> factory.columnEditor(id)).as(id.toString())
                    .isInstanceOf(RetriableException.class).hasCause(offline);
        }

        // The other databases are not affected
        assertThat(pair(factory, CS_TABLE).columns()).hasSize(2);
        assertThat(pair(factory, CI_TABLE).columns()).hasSize(1);
        assertThat(factory.tableEditor(new TableId(null, "dbo", "t")).isColumnNameCaseSensitive()).isFalse();
    }
}
