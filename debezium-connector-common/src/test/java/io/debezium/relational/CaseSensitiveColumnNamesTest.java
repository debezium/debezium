/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Types;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.document.Document;
import io.debezium.relational.history.JsonTableChangeSerializer;
import io.debezium.util.Interner;

/**
 * Tests the case-sensitive column-name mode that lets a table hold columns whose names differ only by case, and that the
 * default mode is unchanged.
 */
public class CaseSensitiveColumnNamesTest {

    private static final TableId ID = new TableId("catalog", "schema", "pair");

    private static Column column(String name, int position) {
        return Column.editor().name(name).type("INT").jdbcType(Types.INTEGER).position(position).create();
    }

    private static TableEditor caseSensitiveEditor() {
        return CaseSensitiveRelationalMetadataFactory.INSTANCE.tableEditor().tableId(ID);
    }

    private static TableEditor defaultEditor() {
        return DefaultRelationalMetadataFactory.INSTANCE.tableEditor().tableId(ID);
    }

    private static List<String> names(TableEditor editor) {
        return editor.columns().stream().map(Column::name).collect(Collectors.toList());
    }

    private static List<String> names(Table table) {
        return table.columns().stream().map(Column::name).collect(Collectors.toList());
    }

    private static List<Integer> positions(Table table) {
        return table.columns().stream().map(Column::position).collect(Collectors.toList());
    }

    private static TableEditor pairEditor() {
        final TableEditor editor = caseSensitiveEditor();
        editor.addColumns(column("pair_id", 1), column("Id", 2), column("id", 3), column("Code", 4), column("code", 5));
        editor.setPrimaryKeyNames("pair_id");
        return editor;
    }

    // ---- case-sensitive mode ----

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepBothColumnsOfAPairInOrderInCaseSensitiveMode() {
        final Table table = pairEditor().create();
        assertThat(names(table)).containsExactly("pair_id", "Id", "id", "Code", "code");
        assertThat(positions(table)).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldLookUpEachExactNameOfAPairInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        assertThat(editor.columnWithName("Id").name()).isEqualTo("Id");
        assertThat(editor.columnWithName("id").name()).isEqualTo("id");
        final Table table = editor.create();
        assertThat(table.columnWithName("Id").name()).isEqualTo("Id");
        assertThat(table.columnWithName("id").name()).isEqualTo("id");
        assertThat(table.columnWithName("Code").position()).isEqualTo(4);
        assertThat(table.columnWithName("code").position()).isEqualTo(5);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldMatchOnlyExactNameInCaseSensitiveMode() {
        final TableEditor single = caseSensitiveEditor().addColumns(column("Id", 1));
        assertThat(single.columnWithName("ID")).isNull();
        assertThat(single.columnWithName("id")).isNull();
        assertThat(single.columnWithName("Id").name()).isEqualTo("Id");
        final Table singleTable = single.create();
        assertThat(singleTable.columnWithName("ID")).isNull();
        assertThat(singleTable.columnWithName("id")).isNull();
        assertThat(singleTable.columnWithName("Id").name()).isEqualTo("Id");

        final TableEditor pair = pairEditor();
        assertThat(pair.columnWithName("ID")).isNull();
        assertThat(pair.columnWithName("Id").name()).isEqualTo("Id");
        assertThat(pair.columnWithName("id").name()).isEqualTo("id");
        final Table pairTable = pair.create();
        assertThat(pairTable.columnWithName("ID")).isNull();
        assertThat(pairTable.columnWithName("Id").name()).isEqualTo("Id");
        assertThat(pairTable.columnWithName("id").name()).isEqualTo("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotRemoveColumnByNameInAnotherCaseInCaseSensitiveMode() {
        final TableEditor editor = caseSensitiveEditor().addColumns(column("Id", 1));
        editor.removeColumn("ID");
        assertThat(names(editor)).containsExactly("Id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldFailRenameAndReorderByNameInAnotherCaseInCaseSensitiveMode() {
        final TableEditor editor = caseSensitiveEditor().addColumns(column("Id", 1));
        assertThatThrownBy(() -> editor.renameColumn("ID", "x")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> editor.reorderColumn("ID", null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldReplaceOnlyOnExactNameWhenAddingInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        editor.addColumn(Column.editor().name("Id").type("BIGINT").jdbcType(Types.BIGINT).position(99).create());
        assertThat(names(editor)).containsExactly("pair_id", "Id", "id", "Code", "code");
        assertThat(editor.columnWithName("Id").typeName()).isEqualTo("BIGINT");
        assertThat(editor.columnWithName("Id").position()).isEqualTo(2);
        assertThat(editor.columnWithName("id").typeName()).isEqualTo("INT");

        // a name that matches case-insensitively but not exactly is a new column, never a replacement
        editor.addColumn(column("ID", 0));
        assertThat(names(editor)).containsExactly("pair_id", "Id", "id", "Code", "code", "ID");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4, 5, 6);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldRemoveOnlyTheNamedColumnInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        editor.removeColumn("id");
        assertThat(names(editor)).containsExactly("pair_id", "Id", "Code", "code");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4);
        editor.removeColumn("Id");
        assertThat(names(editor)).containsExactly("pair_id", "Code", "code");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepPrimaryKeyOfOtherPairMemberOnRemoveInCaseSensitiveMode() {
        final TableEditor editor = caseSensitiveEditor();
        editor.addColumns(column("Id", 1), column("id", 2));
        editor.setPrimaryKeyNames("Id");
        editor.removeColumn("id");
        assertThat(editor.primaryKeyColumnNames()).containsExactly("Id");
        assertThat(editor.create().primaryKeyColumnNames()).containsExactly("Id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldReorderByExactNameInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        // move "pair_id" after the last column (append path)
        editor.reorderColumn("pair_id", "code");
        assertThat(names(editor)).containsExactly("Id", "id", "Code", "code", "pair_id");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4, 5);

        // move one half of the pair to the front, and the other after the first column
        editor.reorderColumn("id", null);
        assertThat(names(editor)).containsExactly("id", "Id", "Code", "code", "pair_id");
        editor.reorderColumn("code", "id");
        assertThat(names(editor)).containsExactly("id", "code", "Id", "Code", "pair_id");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldRenameOnlyTheNamedColumnInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        editor.renameColumn("id", "other");
        assertThat(names(editor)).containsExactly("pair_id", "Id", "other", "Code", "code");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4, 5);

        // a case-only rename changes the stored name, and keeps the position and the sibling
        editor.renameColumn("code", "CODE");
        assertThat(names(editor)).containsExactly("pair_id", "Id", "other", "Code", "CODE");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldCarryPrimaryKeyOnRenameInCaseSensitiveMode() {
        final TableEditor editor = caseSensitiveEditor();
        editor.addColumns(column("Id", 1), column("id", 2));
        editor.setPrimaryKeyNames("id");
        editor.renameColumn("id", "ID");
        assertThat(names(editor)).containsExactly("Id", "ID");
        assertThat(editor.primaryKeyColumnNames()).containsExactly("ID");
        assertThat(editor.create().primaryKeyColumnNames()).containsExactly("ID");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldRenameInPlaceToSameNameInCaseSensitiveMode() {
        final TableEditor editor = pairEditor();
        editor.renameColumn("Id", "Id");
        assertThat(names(editor)).containsExactly("pair_id", "Id", "id", "Code", "code");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepCaseSensitiveModeThroughEdit() {
        final Table table = pairEditor().create();
        assertThat(table.isColumnNameCaseSensitive()).isTrue();
        final TableEditor edited = table.edit();
        assertThat(names(edited)).containsExactly("pair_id", "Id", "id", "Code", "code");
        edited.addColumn(column("ID", 0));
        edited.removeColumn("code");
        final Table second = edited.create();
        assertThat(names(second)).containsExactly("pair_id", "Id", "id", "Code", "ID");
        assertThat(second.isColumnNameCaseSensitive()).isTrue();
        assertThat(positions(second)).containsExactly(1, 2, 3, 4, 5);
        assertThat(second.edit().columnWithName("id").name()).isEqualTo("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepPairThroughJsonSerializerWithCaseSensitiveFactory() {
        final CaseSensitiveRelationalMetadataFactory factory = CaseSensitiveRelationalMetadataFactory.INSTANCE;
        final JsonTableChangeSerializer serializer = new JsonTableChangeSerializer(factory);
        final Table table = pairEditor().create();

        final Document document = serializer.toDocument(table);
        final Table restored = serializer.fromDocument(ID, document);

        assertThat(names(restored)).containsExactly("pair_id", "Id", "id", "Code", "code");
        assertThat(positions(restored)).containsExactly(1, 2, 3, 4, 5);
        assertThat(restored.primaryKeyColumnNames()).containsExactly("pair_id");
        assertThat(restored.isColumnNameCaseSensitive()).isTrue();
        assertThat(restored).isEqualTo(table);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldMergePairThroughJsonSerializerWithDefaultFactory() {
        // documents the contrast: only the case-sensitive factory keeps the pair on recovery
        final JsonTableChangeSerializer serializer = new JsonTableChangeSerializer(DefaultRelationalMetadataFactory.INSTANCE);
        final Document document = serializer.toDocument(pairEditor().create());
        final Table restored = serializer.fromDocument(ID, document);
        assertThat(restored.columns()).hasSize(3);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldCreateCaseSensitiveEditorsOnlyFromCaseSensitiveFactory() {
        final RelationalMetadataFactory caseSensitive = CaseSensitiveRelationalMetadataFactory.INSTANCE;
        assertThat(caseSensitive.tableEditor().isColumnNameCaseSensitive()).isTrue();
        assertThat(caseSensitive.tableEditor(ID).isColumnNameCaseSensitive()).isTrue();
        assertThat(caseSensitive.columnEditor().isNameCaseSensitive()).isTrue();
        assertThat(caseSensitive.columnEditor(ID).isNameCaseSensitive()).isTrue();

        final RelationalMetadataFactory defaultFactory = DefaultRelationalMetadataFactory.INSTANCE;
        assertThat(defaultFactory.tableEditor().isColumnNameCaseSensitive()).isFalse();
        assertThat(defaultFactory.tableEditor(ID).isColumnNameCaseSensitive()).isFalse();
        assertThat(defaultFactory.columnEditor().isNameCaseSensitive()).isFalse();
        assertThat(defaultFactory.columnEditor(ID).isNameCaseSensitive()).isFalse();
    }

    // ---- the mode is chosen per table by the factory ----

    private static final TableId CS_ID = new TableId("cs", "schema", "pair");
    private static final TableId CI_ID = new TableId("ci", "schema", "pair");
    private static final RelationalMetadataFactory PER_CATALOG = CatalogCaseSensitiveRelationalMetadataFactory.INSTANCE;

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldSetTableIdAndUseTableEditorInDefaultTableEditorWithId() {
        final TableEditor editor = new RelationalMetadataFactory() {
            @Override
            public ColumnEditor columnEditor() {
                return DefaultRelationalMetadataFactory.INSTANCE.columnEditor();
            }

            @Override
            public TableEditor tableEditor() {
                return CaseSensitiveRelationalMetadataFactory.INSTANCE.tableEditor();
            }
        }.tableEditor(ID);
        assertThat(editor.tableId()).isEqualTo(ID);
        // the editor comes from tableEditor(), which here is case-sensitive
        assertThat(editor.addColumns(column("Id", 1), column("id", 2)).create().columns()).hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldChooseModeByTableInOverwriteTable() {
        final Tables tables = new Tables(false, PER_CATALOG);
        final List<Column> pair = List.of(column("Id", 1), column("id", 2));
        tables.overwriteTable(CS_ID, pair, List.of(), null, List.of());
        tables.overwriteTable(CI_ID, pair, List.of(), null, List.of());
        assertThat(names(tables.forTable(CS_ID))).containsExactly("Id", "id");
        assertThat(tables.forTable(CS_ID).columnWithName("ID")).isNull();
        assertThat(names(tables.forTable(CI_ID))).containsExactly("id");
        assertThat(tables.forTable(CI_ID).columnWithName("ID")).isNotNull();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldChooseModeByTableInEditOrCreateTable() {
        final Tables tables = new Tables(false, PER_CATALOG);
        assertThat(names(tables.editOrCreateTable(CS_ID).addColumns(column("Id", 1), column("id", 2)).create()))
                .containsExactly("Id", "id");
        assertThat(names(tables.editOrCreateTable(CI_ID).addColumns(column("Id", 1), column("id", 2)).create()))
                .containsExactly("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldChooseModeByTableInJsonSerializer() {
        final JsonTableChangeSerializer serializer = new JsonTableChangeSerializer(PER_CATALOG);
        final Document document = new JsonTableChangeSerializer(CaseSensitiveRelationalMetadataFactory.INSTANCE)
                .toDocument(caseSensitiveEditorFor(CS_ID).create());

        final Table caseSensitive = serializer.fromDocument(CS_ID, document);
        assertThat(names(caseSensitive)).containsExactly("pair_id", "Id", "id", "Code", "code");
        assertThat(caseSensitive.isColumnNameCaseSensitive()).isTrue();
        assertThat(caseSensitive.columns()).extracting(c -> c.isNameCaseSensitive()).containsOnly(true);

        final Table merged = serializer.fromDocument(CI_ID, document);
        assertThat(merged.columns()).hasSize(3);
        assertThat(merged.isColumnNameCaseSensitive()).isFalse();
    }

    private static TableEditor caseSensitiveEditorFor(TableId id) {
        return CaseSensitiveRelationalMetadataFactory.INSTANCE.tableEditor(id)
                .addColumns(column("pair_id", 1), column("Id", 2), column("id", 3), column("Code", 4), column("code", 5))
                .setPrimaryKeyNames("pair_id");
    }

    // ---- the flag on columns ----

    private static Column columnWithFlag(String name, int position, boolean nameCaseSensitive) {
        return Column.editor().name(name).type("INT").jdbcType(Types.INTEGER).position(position).nameCaseSensitive(nameCaseSensitive).create();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldCompareColumnNamesIgnoringCaseWhenNotCaseSensitive() {
        final Column upper = columnWithFlag("Id", 1, false);
        final Column lower = columnWithFlag("id", 1, false);
        assertThat(upper).isEqualTo(lower);
        assertThat(upper.hashCode()).isEqualTo(lower.hashCode());
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldCompareColumnNamesWithCaseWhenCaseSensitive() {
        final Column upper = columnWithFlag("Id", 1, true);
        final Column lower = columnWithFlag("id", 1, true);
        assertThat(upper).isNotEqualTo(lower);
        assertThat(upper).isEqualTo(columnWithFlag("Id", 1, true));
        assertThat(upper.hashCode()).isEqualTo(columnWithFlag("Id", 1, true).hashCode());
        // hashCode stays consistent with equals: the names that differ only by case share the hash code
        assertThat(upper.hashCode()).isEqualTo(lower.hashCode());
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotEqualColumnOfAnotherModeWithTheSameName() {
        final Column caseSensitive = columnWithFlag("Id", 1, true);
        final Column notCaseSensitive = columnWithFlag("Id", 1, false);
        assertThat(caseSensitive).isNotEqualTo(notCaseSensitive);
        assertThat(notCaseSensitive).isNotEqualTo(caseSensitive);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepFlagThroughEditCreateAndRename() {
        final Column column = columnWithFlag("Id", 1, true);
        assertThat(column.isNameCaseSensitive()).isTrue();
        assertThat(column.edit().create().isNameCaseSensitive()).isTrue();
        assertThat(column.edit().name("id").create().isNameCaseSensitive()).isTrue();
        assertThat(columnWithFlag("Id", 1, false).edit().create().isNameCaseSensitive()).isFalse();

        final Table table = caseSensitiveEditor().addColumns(column("Id", 1)).create();
        final Table renamed = table.edit().renameColumn("Id", "id").create();
        assertThat(renamed.columnWithName("id").isNameCaseSensitive()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldSetTheModeOfTheTableOnTheColumnsItHolds() {
        // a case-sensitive column added to a default-mode table loses the flag ...
        final TableEditor defaultModeEditor = defaultEditor().addColumns(columnWithFlag("Id", 1, true));
        assertThat(defaultModeEditor.columnWithName("Id").isNameCaseSensitive()).isFalse();
        assertThat(defaultModeEditor.create().columnWithName("Id").isNameCaseSensitive()).isFalse();

        // ... and a default column added to a case-sensitive table gains it
        final TableEditor caseSensitiveModeEditor = caseSensitiveEditor().addColumns(columnWithFlag("Id", 1, false));
        assertThat(caseSensitiveModeEditor.columnWithName("Id").isNameCaseSensitive()).isTrue();
        assertThat(caseSensitiveModeEditor.create().columnWithName("Id").isNameCaseSensitive()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotTreatEmptyTablesOfDifferentModesAsEqual() {
        final Table caseSensitive = caseSensitiveEditor().create();
        final Table notCaseSensitive = defaultEditor().create();
        assertThat(caseSensitive).isNotEqualTo(notCaseSensitive);
        assertThat(notCaseSensitive).isNotEqualTo(caseSensitive);
        assertThat(caseSensitive).isEqualTo(caseSensitiveEditor().create());
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldKeepOwnNamesOfCaseSensitiveTablesWithMemoryOptimization() {
        Interner.activate(Interner.Mode.SHARED);
        try {
            final Table first = caseSensitiveEditor().tableId(new TableId("catalog", "schema", "first")).addColumns(columnWithFlag("Id", 1, true)).create();
            final Table second = caseSensitiveEditor().tableId(new TableId("catalog", "schema", "second")).addColumns(columnWithFlag("id", 1, true)).create();
            assertThat(names(first)).containsExactly("Id");
            assertThat(names(second)).containsExactly("id");
            assertThat(first.columnWithName("Id").name()).isEqualTo("Id");
            assertThat(second.columnWithName("id").name()).isEqualTo("id");
        }
        finally {
            Interner.clear();
            Interner.activate(Interner.Mode.OFF);
        }
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldCreateColumnEditorForTheModeOfTheTable() {
        final RelationalMetadataFactory factory = CatalogCaseSensitiveRelationalMetadataFactory.INSTANCE;
        final TableId caseSensitiveTable = new TableId(CatalogCaseSensitiveRelationalMetadataFactory.CASE_SENSITIVE_CATALOG, "schema", "t");
        final TableId otherTable = new TableId("other", "schema", "t");
        assertThat(factory.columnEditor(caseSensitiveTable).isNameCaseSensitive()).isTrue();
        assertThat(factory.columnEditor(otherTable).isNameCaseSensitive()).isFalse();
        assertThat(factory.columnEditor(caseSensitiveTable).name("Id").type("INT").create().isNameCaseSensitive()).isTrue();
        assertThat(factory.columnEditor(otherTable).name("Id").type("INT").create().isNameCaseSensitive()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldRejectCaseSensitiveNamesOnEditorThatDoesNotSupportThem() {
        // a minimal editor that only has the default methods of the interface
        final ColumnEditor editor = (ColumnEditor) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ ColumnEditor.class },
                (proxy, method, args) -> method.isDefault() ? InvocationHandler.invokeDefault(proxy, method, args) : null);
        assertThat(editor.isNameCaseSensitive()).isFalse();
        assertThat(editor.nameCaseSensitive(false)).isSameAs(editor);
        assertThatThrownBy(() -> editor.nameCaseSensitive(true)).isInstanceOf(UnsupportedOperationException.class);
    }

    // ---- default mode, unchanged ----

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldMergeColumnsDifferingOnlyByCaseInDefaultMode() {
        final TableEditor editor = defaultEditor();
        editor.addColumns(column("Id", 1), column("id", 2));
        assertThat(names(editor)).containsExactly("id");
        assertThat(editor.columnWithName("ID").name()).isEqualTo("id");
        assertThat(editor.columnWithName("Id").name()).isEqualTo("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldLookUpCaseInsensitivelyInDefaultMode() {
        final TableEditor editor = defaultEditor();
        editor.addColumns(column("Alpha", 1), column("beta", 2));
        assertThat(editor.columnWithName("ALPHA").name()).isEqualTo("Alpha");
        final Table table = editor.create();
        assertThat(table.columnWithName("ALPHA").name()).isEqualTo("Alpha");
        assertThat(table.columnWithName("BETA").name()).isEqualTo("beta");
        assertThat(table.columnWithName("gamma")).isNull();
        assertThat(table.isColumnNameCaseSensitive()).isFalse();
        assertThat(table.edit().create().isColumnNameCaseSensitive()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldRenameAndReorderAsBeforeInDefaultMode() {
        final TableEditor editor = defaultEditor();
        editor.addColumns(column("A", 1), column("B", 2), column("C", 3));
        editor.renameColumn("b", "B2");
        assertThat(names(editor)).containsExactly("A", "B2", "C");
        editor.renameColumn("a", "A");
        assertThat(names(editor)).containsExactly("A", "B2", "C");
        editor.reorderColumn("A", "C");
        assertThat(names(editor)).containsExactly("B2", "C", "A");
        assertThat(positions(editor.create())).containsExactly(1, 2, 3);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldFindColumnAfterCaseOnlyRenameThatChangesTheKeyInDefaultMode() {
        // "\u0130D" and "id" are equal ignoring case, but their lower-cased forms, the map keys, differ
        final TableEditor editor = defaultEditor();
        editor.addColumns(column("\u0130D", 1), column("other", 2));
        editor.renameColumn("\u0130D", "id");
        assertThat(names(editor)).containsExactly("id", "other");
        assertThat(editor.columnWithName("id").name()).isEqualTo("id");
        assertThat(editor.create().columnWithName("id").name()).isEqualTo("id");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldResolveNamesAsBeforeOnDefaultModeTableWithPair() {
        // a default-mode table can still hold a pair when it is built directly from a column list (for example from
        // JDBC metadata, where the connector only warns); its lookup stays as before: the last such column wins
        final Table table = new TableImpl(ID, List.of(column("Id", 1), column("id", 2), column("Other", 3)), List.of(), null, null, List.of());
        assertThat(table.columns()).extracting(Column::name).containsExactly("Id", "id", "Other");
        assertThat(table.columnWithName("Id").position()).isEqualTo(2);
        assertThat(table.columnWithName("id").position()).isEqualTo(2);
        assertThat(table.columnWithName("ID").position()).isEqualTo(2);
        assertThat(table.columnWithName("OTHER").name()).isEqualTo("Other");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotInternTableAsOneWithDifferentlyCasedColumnNames() {
        Interner.activate(Interner.Mode.SHARED);
        try {
            final Tables tables = new Tables();
            final TableEditor first = caseSensitiveEditor().addColumns(columnWithFlag("Id", 1, true), columnWithFlag("id", 2, true));
            final TableEditor second = caseSensitiveEditor().addColumns(columnWithFlag("ID", 1, true), columnWithFlag("ID2", 2, true));
            final TableEditor third = caseSensitiveEditor().addColumns(columnWithFlag("id", 1, true), columnWithFlag("Id", 2, true));
            tables.overwriteTable(first.create());
            tables.overwriteTable(second.create());
            assertThat(names(tables.forTable(ID))).containsExactly("ID", "ID2");
            tables.overwriteTable(third.create());
            assertThat(names(tables.forTable(ID))).containsExactly("id", "Id");
            tables.updateTable(ID, t -> t.edit().renameColumn("id", "ID").create());
            assertThat(names(tables.forTable(ID))).containsExactly("ID", "Id");
        }
        finally {
            Interner.clear();
            Interner.activate(Interner.Mode.OFF);
        }
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotShareLookupBetweenCaseSensitiveModeTablesWhenInterning() {
        Interner.activate(Interner.Mode.SHARED);
        try {
            // two different tables whose only difference is the case of a column name
            final Table first = caseSensitiveEditor().tableId(new TableId("catalog", "schema", "first")).addColumns(columnWithFlag("Val", 1, true)).create();
            final Table second = caseSensitiveEditor().tableId(new TableId("catalog", "schema", "second")).addColumns(columnWithFlag("val", 1, true)).create();
            assertThat(first.columnWithName("Val").name()).isEqualTo("Val");
            assertThat(first.columnWithName("val")).isNull();
            assertThat(second.columnWithName("val").name()).isEqualTo("val");
            assertThat(second.columnWithName("Val")).isNull();
        }
        finally {
            Interner.clear();
            Interner.activate(Interner.Mode.OFF);
        }
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldNotTreatTablesWithSwappedPairAsEqualInCaseSensitiveMode() {
        // Val and val swap places, for example after the first is dropped and added again; the columns have the same
        // type and positions, and column equality ignores the case of the name
        final Table before = caseSensitiveEditor().addColumns(column("pk", 1), column("Val", 2), column("val", 3)).create();
        final Table after = caseSensitiveEditor().addColumns(column("pk", 1), column("val", 2), column("Val", 3)).create();
        assertThat(after).isNotEqualTo(before);

        final Tables tables = new Tables(false, CaseSensitiveRelationalMetadataFactory.INSTANCE);
        tables.overwriteTable(ID, before.columns(), List.of("pk"), null, List.of());
        tables.drainChanges();
        tables.overwriteTable(ID, after.columns(), List.of("pk"), null, List.of());
        assertThat(tables.drainChanges()).containsExactly(ID);
        assertThat(names(tables.forTable(ID))).containsExactly("pk", "val", "Val");
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldTreatCaseOnlyRenameAsChangeInCaseSensitiveMode() {
        final Table before = caseSensitiveEditor().addColumns(column("pk", 1), column("Note", 2)).create();
        final Table after = before.edit().renameColumn("Note", "note").create();
        assertThat(names(after)).containsExactly("pk", "note");
        assertThat(after).isNotEqualTo(before);
    }

    @Test
    @FixFor("debezium/dbz#3333")
    public void shouldLookUpNonAsciiNamesIgnoringCaseAsBefore() {
        // the default-mode lookup folds names as String.CASE_INSENSITIVE_ORDER does, like the lookup it replaces
        final Table table = Table.editor().tableId(ID).addColumns(column("\u039F\u0394\u039F\u03A3", 1), column("\u0130D", 2)).create();
        assertThat(table.columnWithName("\u03BF\u03B4\u03BF\u03C3").name()).isEqualTo("\u039F\u0394\u039F\u03A3");
        assertThat(table.columnWithName("id").name()).isEqualTo("\u0130D");
    }
}
