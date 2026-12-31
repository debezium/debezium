/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.connection.pgoutput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresSchema;
import io.debezium.connector.postgresql.PostgresType;
import io.debezium.connector.postgresql.TestHelper;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.connection.MessageDecoderContext;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.doc.FixFor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;

public class PgOutputMessageDecoderTest {

    @Test
    @FixFor("debezium/dbz#2534")
    void shouldPreserveSchemaCommentsWhenResolvingRelationMetadata() {
        final PostgresType postgresType = new PostgresType.Builder(
                null, "int4", 23, Types.INTEGER, TypeRegistry.NO_TYPE_MODIFIER, null).build();
        final ColumnMetaData column = new ColumnMetaData(
                "id", postgresType, true, false, false, null, "Column comment", TypeRegistry.NO_TYPE_MODIFIER, "int4");
        final PgOutputRelationMetaData metadata = new PgOutputRelationMetaData(
                1, "public", "comment_test", "Table comment", List.of(column), List.of("id"));

        final Table table = PgOutputMessageDecoder.resolveRelationFromMetadata(metadata);

        assertThat(table.comment()).isEqualTo("Table comment");
        assertThat(table.columnWithName("id").comment()).isEqualTo("Column comment");
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldReusePrimaryKeyMetadataButRefreshColumnMetadataForAnUnchangedRelationMessageWhenCachingIsEnabled() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        TypeRegistry typeRegistry = mockTypeRegistry();
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);
        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);

        verify(connection, times(2)).getTableColumnsForDecoder(any(), any());
        verify(connection, times(1)).readPrimaryKeyNames(any(), any());
        verify(schema, times(2)).applySchemaChangesForTable(any(Integer.class), any(Table.class));
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldRefreshMetadataWhenRelationMessageChanges() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        TypeRegistry typeRegistry = mockTypeRegistry();
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);
        decoder.processNotEmptyMessage(relationMessage(42, 8), null, typeRegistry);

        verify(connection, times(2)).getTableColumnsForDecoder(any(), any());
        verify(connection, times(2)).readPrimaryKeyNames(any(), any());
        verify(schema, times(2)).applySchemaChangesForTable(any(Integer.class), any(Table.class));
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldKeepRefreshingMetadataWhenCachingIsDisabled() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(false);
        TypeRegistry typeRegistry = mockTypeRegistry();
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);
        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);

        verify(connection, times(2)).getTableColumnsForDecoder(any(), any());
        verify(connection, times(2)).readPrimaryKeyNames(any(), any());
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldNotCachePrimaryKeyMetadataForNonDefaultReplicaIdentity() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4, 'f', 1), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(relationMessage(42, 4, 'f', 1), null, mockTypeRegistry());

        verify(connection, times(2)).readPrimaryKeyNames(any(), any());
        verify(connection, times(2)).getTableColumnsForDecoder(any(), any());
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldNotCachePrimaryKeyMetadataWhenRelationMessageHasNoPrimaryKeyColumns() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 0), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 0), null, mockTypeRegistry());

        verify(connection, times(2)).readPrimaryKeyNames(any(), any());
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldPreserveCompositePrimaryKeyColumnOrderWhenReusingCachedPrimaryKey() throws Exception {
        PostgresConnection connection = mockConnection();
        when(connection.getTableColumnsForDecoder(any(), any())).thenReturn(List.of(
                Column.editor().name("a").type("int4").create(),
                Column.editor().name("b").type("int4").create()));
        when(connection.readPrimaryKeyNames(any(), any())).thenReturn(new ArrayList<>(List.of("b", "a")));
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(compositeKeyRelationMessage(42, 'd'), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(compositeKeyRelationMessage(42, 'd'), null, mockTypeRegistry());

        ArgumentCaptor<Table> tableCaptor = ArgumentCaptor.forClass(Table.class);
        verify(connection, times(1)).readPrimaryKeyNames(any(), any());
        verify(schema, times(2)).applySchemaChangesForTable(any(Integer.class), tableCaptor.capture());
        assertThat(tableCaptor.getAllValues().get(0).primaryKeyColumnNames()).containsExactly("b", "a");
        assertThat(tableCaptor.getAllValues().get(1).primaryKeyColumnNames()).containsExactly("b", "a");
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldEvictCachedPrimaryKeyWhenReplicaIdentityChangesToNonDefault() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 1), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(relationMessage(42, 4, 'f', 1), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 1), null, mockTypeRegistry());

        verify(connection, times(3)).readPrimaryKeyNames(any(), any());
    }

    @Test
    @FixFor("debezium/dbz#3374")
    void shouldNotCachePrimaryKeyMetadataWhenJdbcPrimaryKeyDiffersFromRelationMessage() throws Exception {
        PostgresConnection connection = mockConnection();
        when(connection.readPrimaryKeyNames(any(), any())).thenReturn(new ArrayList<>(List.of("other_id")));
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 1), null, mockTypeRegistry());
        decoder.processNotEmptyMessage(relationMessage(42, 4, 'd', 1), null, mockTypeRegistry());

        verify(connection, times(2)).readPrimaryKeyNames(any(), any());
    }

    private static PostgresConnectorConfig connectorConfig(boolean cacheEnabled) {
        Configuration config = TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.PGOUTPUT_RELATION_METADATA_CACHE, cacheEnabled)
                .build();
        return new PostgresConnectorConfig(config);
    }

    private static PostgresConnection mockConnection() throws Exception {
        PostgresConnection connection = mock(PostgresConnection.class);
        Connection jdbcConnection = mock(Connection.class);
        when(connection.connection()).thenReturn(jdbcConnection);
        when(jdbcConnection.getMetaData()).thenReturn(mock(DatabaseMetaData.class));
        when(connection.getTableColumnsForDecoder(any(), any())).thenReturn(List.of(Column.editor().name("id").type("int4").create()));
        when(connection.readPrimaryKeyNames(any(), any())).thenReturn(new ArrayList<>(List.of("id")));
        return connection;
    }

    private static TypeRegistry mockTypeRegistry() {
        TypeRegistry typeRegistry = mock(TypeRegistry.class);
        PostgresType postgresType = new PostgresType.Builder(null, "int4", 23, Types.INTEGER, TypeRegistry.NO_TYPE_MODIFIER, null).build();
        when(typeRegistry.get(23)).thenReturn(postgresType);
        return typeRegistry;
    }

    private static ByteBuffer relationMessage(int relationId, int typeModifier) {
        return relationMessage(relationId, typeModifier, 'd', 1);
    }

    private static ByteBuffer relationMessage(int relationId, int typeModifier, char replicaIdentity, int columnFlags) {
        ByteBuffer buffer = ByteBuffer.allocate(64);
        buffer.put((byte) 'R');
        buffer.putInt(relationId);
        putString(buffer, "public");
        putString(buffer, "test_table");
        buffer.put((byte) replicaIdentity);
        buffer.putShort((short) 1);
        buffer.put((byte) columnFlags);
        putString(buffer, "id");
        buffer.putInt(23);
        buffer.putInt(typeModifier);
        buffer.flip();
        return buffer;
    }

    private static ByteBuffer compositeKeyRelationMessage(int relationId, char replicaIdentity) {
        ByteBuffer buffer = ByteBuffer.allocate(128);
        buffer.put((byte) 'R');
        buffer.putInt(relationId);
        putString(buffer, "public");
        putString(buffer, "test_table");
        buffer.put((byte) replicaIdentity);
        buffer.putShort((short) 2);
        buffer.put((byte) 1);
        putString(buffer, "a");
        buffer.putInt(23);
        buffer.putInt(4);
        buffer.put((byte) 1);
        putString(buffer, "b");
        buffer.putInt(23);
        buffer.putInt(4);
        buffer.flip();
        return buffer;
    }

    private static void putString(ByteBuffer buffer, String value) {
        buffer.put(value.getBytes(StandardCharsets.UTF_8));
        buffer.put((byte) 0);
    }
}
