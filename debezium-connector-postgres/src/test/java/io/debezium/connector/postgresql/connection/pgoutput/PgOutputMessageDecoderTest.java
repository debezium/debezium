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
    void shouldReuseMetadataForAnUnchangedRelationMessageWhenCachingIsEnabled() throws Exception {
        PostgresConnection connection = mockConnection();
        PostgresSchema schema = mock(PostgresSchema.class);
        PostgresConnectorConfig config = connectorConfig(true);
        TypeRegistry typeRegistry = mockTypeRegistry();
        PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(new MessageDecoderContext(config, schema), connection);

        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);
        decoder.processNotEmptyMessage(relationMessage(42, 4), null, typeRegistry);

        verify(connection, times(1)).getTableColumnsForDecoder(any(), any());
        verify(connection, times(1)).readPrimaryKeyNames(any(), any());
        verify(schema, times(1)).applySchemaChangesForTable(any(Integer.class), any(Table.class));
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
        ByteBuffer buffer = ByteBuffer.allocate(64);
        buffer.put((byte) 'R');
        buffer.putInt(relationId);
        putString(buffer, "public");
        putString(buffer, "test_table");
        buffer.put((byte) 'd');
        buffer.putShort((short) 1);
        buffer.put((byte) 1);
        putString(buffer, "id");
        buffer.putInt(23);
        buffer.putInt(typeModifier);
        buffer.flip();
        return buffer;
    }

    private static void putString(ByteBuffer buffer, String value) {
        buffer.put(value.getBytes(StandardCharsets.UTF_8));
        buffer.put((byte) 0);
    }
}
