/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.doc.FixFor;
import io.debezium.relational.CatalogCaseSensitiveRelationalMetadataFactory;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalMetadataFactory;
import io.debezium.relational.TableId;
import io.debezium.util.Interner;

/**
 * Tests the duplicate column name check (debezium/dbz#1147) in {@link JdbcConnection#getColumnsDetails} for a connector whose
 * metadata factory keeps column names exactly for some tables.
 */
public class JdbcConnectionCaseOnlyColumnsTest {

    private static final RelationalMetadataFactory PER_CATALOG = CatalogCaseSensitiveRelationalMetadataFactory.INSTANCE;

    private static class TestConnection extends JdbcConnection {
        private final RelationalMetadataFactory factory;

        TestConnection(RelationalMetadataFactory factory) {
            super(JdbcConfiguration.empty(), config -> null, "\"", "\"");
            this.factory = factory;
        }

        @Override
        protected RelationalMetadataFactory metadataFactory() {
            return factory == null ? super.metadataFactory() : factory;
        }

        Map<TableId, List<Column>> read(String catalog, boolean throwOnMismatch) throws SQLException {
            final DatabaseMetaData metadata = mock(DatabaseMetaData.class);
            when(metadata.getSearchStringEscape()).thenReturn("\\");
            final ResultSet rs = mock(ResultSet.class);
            final String[] names = { "Id", "id", "Other" };
            final int[] row = { -1 };
            when(rs.next()).thenAnswer(i -> ++row[0] < names.length);
            when(rs.getString(1)).thenReturn(catalog);
            when(rs.getString(2)).thenReturn("dbo");
            when(rs.getString(3)).thenReturn("pair");
            when(rs.getString(4)).thenAnswer(i -> names[row[0]]);
            when(rs.getString(6)).thenReturn("int");
            when(rs.getInt(5)).thenReturn(java.sql.Types.INTEGER);
            when(metadata.getColumns(any(), any(), any(), any())).thenReturn(rs);
            return getColumnsDetails(catalog, "dbo", "pair", null, null, metadata, new HashSet<>(), throwOnMismatch);
        }
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldReadBothColumnsOfCaseSensitiveTableEvenWhenThrowingIsRequested() throws Exception {
        final Map<TableId, List<Column>> columns = new TestConnection(PER_CATALOG).read("cs", true);
        assertThat(columns.values().iterator().next().stream().map(Column::name).collect(Collectors.toList()))
                .containsExactly("Id", "id", "Other");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldThrowForDefaultTableWhenThrowingIsRequested() {
        assertThatThrownBy(() -> new TestConnection(PER_CATALOG).read("ci", true))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("differ only by case")
                .hasMessageEndingWith("Please rename one of the duplicate columns before running Debezium.");
        assertThatThrownBy(() -> new TestConnection(null).read("cs", true))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("differ only by case");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldOnlyWarnForDefaultTableOtherwise() throws Exception {
        final Map<TableId, List<Column>> columns = new TestConnection(PER_CATALOG).read("ci", false);
        assertThat(columns.values().iterator().next()).hasSize(3);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldMarkColumnsOfCaseSensitiveTableAndKeepTheirNamesWithMemoryOptimization() throws Exception {
        Interner.activate(Interner.Mode.SHARED);
        try {
            final List<Column> caseSensitive = new TestConnection(PER_CATALOG).read("cs", false).values().iterator().next();
            assertThat(caseSensitive).extracting(c -> c.isNameCaseSensitive()).containsExactly(true, true, true);
            assertThat(caseSensitive).extracting(Column::name).containsExactly("Id", "id", "Other");

            final List<Column> notCaseSensitive = new TestConnection(PER_CATALOG).read("ci", false).values().iterator().next();
            assertThat(notCaseSensitive).extracting(c -> c.isNameCaseSensitive()).containsExactly(false, false, false);
        }
        finally {
            Interner.clear();
            Interner.activate(Interner.Mode.OFF);
        }
    }
}
