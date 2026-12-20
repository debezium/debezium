/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.processors.reselect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;

import io.debezium.bean.StandardBeanNames;
import io.debezium.bean.spi.BeanRegistry;
import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.jdbc.JdbcConnection.ResultSetConsumer;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.ValueConverterProvider;
import io.debezium.schema.FieldNameSelector;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.service.spi.ServiceRegistry;

/**
 * Unit tests for binary (bytes) primary key values passed to the re-select query by {@link ReselectColumnsPostProcessor}.
 * The JDBC layer is mocked; the tests capture the key values that would be bound to the query.
 */
public class ReselectColumnsPostProcessorBinaryKeyTest {

    private static final String DB = "testdb";
    private static final String SCHEMA = "s1";
    private static final String TABLE = "t1";
    private static final String UNAVAILABLE = "__debezium_unavailable_value";

    private final List<Object> capturedKeyValues = new ArrayList<>();

    private JdbcConnection jdbcConnection;
    private BeanRegistry beanRegistry;
    private ServiceRegistry serviceRegistry;
    private Schema valueSchema;
    private Schema keySchema;

    @BeforeEach
    public void before() throws Exception {
        configure(Types.VARBINARY, Schema.BYTES_SCHEMA, BinaryHandlingMode.BYTES);
    }

    private void configure(int idJdbcType, Schema idSchema, BinaryHandlingMode binaryMode) throws Exception {
        final TableId tableId = new TableId(DB, SCHEMA, TABLE);
        final Table table = Table.editor()
                .tableId(tableId)
                .addColumn(Column.editor().name("id").jdbcType(idJdbcType).optional(false).create())
                .addColumn(Column.editor().name("data").create())
                .setPrimaryKeyNames("id")
                .create();

        jdbcConnection = mock(JdbcConnection.class);
        final RelationalDatabaseSchema relationalSchema = mock(RelationalDatabaseSchema.class);
        final RelationalDatabaseConnectorConfig connectorConfig = mock(RelationalDatabaseConnectorConfig.class);
        final ValueConverterProvider valueConverterProvider = mock(ValueConverterProvider.class);
        final CustomConverterRegistry customConverterRegistry = mock(CustomConverterRegistry.class);
        beanRegistry = mock(BeanRegistry.class);
        serviceRegistry = mock(ServiceRegistry.class);

        when(jdbcConnection.createTableId(DB, SCHEMA, TABLE)).thenReturn(tableId);
        when(jdbcConnection.getQualifiedTableName(tableId)).thenReturn(SCHEMA + "." + TABLE);
        when(jdbcConnection.reselectColumns(eq(table), anyList(), anyList(), anyList(), any(Struct.class), any(ResultSetConsumer.class)))
                .thenAnswer(this::answerReselect);

        when(connectorConfig.getUnavailableValuePlaceholder()).thenReturn(UNAVAILABLE.getBytes());
        when(connectorConfig.binaryHandlingMode()).thenReturn(binaryMode);
        when(connectorConfig.isSignalDataCollection(any(TableId.class))).thenReturn(false);
        when(connectorConfig.getFieldNamer()).thenReturn(FieldNameSelector.defaultSelector(SchemaNameAdjuster.NO_OP));
        when(relationalSchema.tableFor(tableId)).thenReturn(table);
        when(valueConverterProvider.converter(any(Column.class), any())).thenReturn(null);
        when(customConverterRegistry.getValueConverter(any(TableId.class), any(Column.class))).thenReturn(Optional.empty());

        when(beanRegistry.lookupByName(StandardBeanNames.CONNECTOR_CONFIG, RelationalDatabaseConnectorConfig.class))
                .thenReturn(connectorConfig);
        when(beanRegistry.lookupByName(StandardBeanNames.VALUE_CONVERTER, ValueConverterProvider.class))
                .thenReturn(valueConverterProvider);
        when(beanRegistry.lookupByName(StandardBeanNames.JDBC_CONNECTION, JdbcConnection.class))
                .thenReturn(jdbcConnection);
        when(beanRegistry.lookupByName(StandardBeanNames.DATABASE_SCHEMA, RelationalDatabaseSchema.class))
                .thenReturn(relationalSchema);
        when(serviceRegistry.tryGetService(CustomConverterRegistry.class)).thenReturn(customConverterRegistry);

        keySchema = SchemaBuilder.struct().name("key").field("id", idSchema).build();
        valueSchema = buildValueSchema(idSchema);
    }

    @Test
    public void keyFromAfterStructIsBoundAsByteArray() throws Exception {
        final byte[] bytes = { 1, 2, 3, (byte) 0xFF };
        reselect(false, ByteBuffer.wrap(bytes));
        assertCapturedBytes(bytes);
    }

    @Test
    public void keyFromEventKeyIsBoundAsByteArray() throws Exception {
        final byte[] bytes = { 10, 20, 30, 40 };
        reselect(true, ByteBuffer.wrap(bytes));
        assertCapturedBytes(bytes);
    }

    @Test
    public void bufferWithNonZeroPositionGivesRemainingBytes() throws Exception {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[]{ 1, 2, 3, 4, 5 });
        buffer.position(2);
        reselect(false, buffer);
        assertCapturedBytes(new byte[]{ 3, 4, 5 });
        assertThat(buffer.position()).isEqualTo(2);
    }

    @Test
    public void sliceWithArrayOffsetGivesOnlySliceBytes() throws Exception {
        final ByteBuffer base = ByteBuffer.wrap(new byte[]{ 9, 9, 7, 8, 9, 9 });
        base.position(2).limit(5);
        final ByteBuffer slice = base.slice();
        assertThat(slice.arrayOffset()).isEqualTo(2);
        reselect(false, slice);
        assertCapturedBytes(new byte[]{ 7, 8, 9 });
    }

    @Test
    public void readOnlyBufferGivesRemainingBytes() throws Exception {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[]{ 4, 5, 6 }).asReadOnlyBuffer();
        assertThat(buffer.hasArray()).isFalse();
        reselect(false, buffer);
        assertCapturedBytes(new byte[]{ 4, 5, 6 });
    }

    @Test
    public void directBufferGivesRemainingBytes() throws Exception {
        final ByteBuffer buffer = ByteBuffer.allocateDirect(3);
        buffer.put(new byte[]{ 1, 2, 3 }).flip();
        reselect(false, buffer);
        assertCapturedBytes(new byte[]{ 1, 2, 3 });
        assertThat(buffer.remaining()).isEqualTo(3);
    }

    @Test
    public void base64KeyIsDecodedToBytes() throws Exception {
        configure(Types.VARBINARY, Schema.STRING_SCHEMA, BinaryHandlingMode.BASE64);
        reselect(false, Base64.getEncoder().encodeToString(new byte[]{ (byte) 0xfb, (byte) 0xff, 1 }));
        assertCapturedBytes(new byte[]{ (byte) 0xfb, (byte) 0xff, 1 });
    }

    @Test
    public void base64UrlSafeKeyIsDecodedToBytes() throws Exception {
        configure(Types.BINARY, Schema.STRING_SCHEMA, BinaryHandlingMode.BASE64_URL_SAFE);
        final byte[] bytes = { (byte) 0xfb, (byte) 0xff, 1 };
        final String encoded = Base64.getUrlEncoder().encodeToString(bytes);
        assertThat(encoded).contains("-").contains("_");
        reselect(true, encoded);
        assertCapturedBytes(bytes);
    }

    @Test
    public void hexKeyIsDecodedToBytes() throws Exception {
        configure(Types.VARBINARY, Schema.STRING_SCHEMA, BinaryHandlingMode.HEX);
        reselect(false, "0102ff");
        assertCapturedBytes(new byte[]{ 1, 2, (byte) 0xff });
    }

    @Test
    public void base64KeyOfBlobColumnIsDecodedToBytes() throws Exception {
        configure(Types.BLOB, Schema.STRING_SCHEMA, BinaryHandlingMode.BASE64);
        reselect(false, Base64.getEncoder().encodeToString(new byte[]{ 0, (byte) 0x80, 2 }));
        assertCapturedBytes(new byte[]{ 0, (byte) 0x80, 2 });
    }

    @Test
    public void hexStringOfNonBinaryColumnIsNotDecoded() throws Exception {
        configure(Types.VARCHAR, Schema.STRING_SCHEMA, BinaryHandlingMode.HEX);
        reselect(false, "0102");
        assertThat(capturedKeyValues).containsExactly("0102");
    }

    @Test
    public void undecodableStringIsLeftUnchanged() throws Exception {
        configure(Types.VARBINARY, Schema.STRING_SCHEMA, BinaryHandlingMode.BASE64);
        reselect(false, "not base64!");
        assertThat(capturedKeyValues).containsExactly("not base64!");
    }

    private void assertCapturedBytes(byte[] expected) {
        assertThat(capturedKeyValues).hasSize(1);
        assertThat(capturedKeyValues.get(0)).isInstanceOf(byte[].class);
        assertThat((byte[]) capturedKeyValues.get(0)).containsExactly(expected);
    }

    private void reselect(boolean useEventKey, Object id) {
        final ReselectColumnsPostProcessor processor = new ReselectColumnsPostProcessor();
        final Map<String, Object> props = new HashMap<>();
        props.put("reselect.null.values", "false");
        props.put("reselect.unavailable.values", "true");
        props.put("reselect.use.event.key", String.valueOf(useEventKey));
        processor.configure(props);
        processor.injectBeanRegistry(beanRegistry);
        processor.injectServiceRegistry(serviceRegistry);

        final Struct key = new Struct(keySchema).put("id", id);
        final Struct after = new Struct(valueSchema.field(Envelope.FieldName.AFTER).schema())
                .put("id", id)
                .put("data", UNAVAILABLE);
        final Struct source = new Struct(valueSchema.field(Envelope.FieldName.SOURCE).schema())
                .put(AbstractSourceInfo.DATABASE_NAME_KEY, DB)
                .put(AbstractSourceInfo.SCHEMA_NAME_KEY, SCHEMA)
                .put(AbstractSourceInfo.TABLE_NAME_KEY, TABLE);
        final Struct value = new Struct(valueSchema)
                .put(Envelope.FieldName.AFTER, after)
                .put(Envelope.FieldName.SOURCE, source)
                .put(Envelope.FieldName.OPERATION, Envelope.Operation.UPDATE.code());

        processor.apply(key, value);
    }

    private boolean answerReselect(InvocationOnMock invocation) throws Exception {
        final List<Object> keyValues = invocation.getArgument(3);
        capturedKeyValues.addAll(keyValues);
        final List<String> columns = invocation.getArgument(1);
        final ResultSetConsumer consumer = invocation.getArgument(5);
        final ResultSet rs = mock(ResultSet.class);
        for (String column : columns) {
            when(rs.getObject(column)).thenReturn("db-" + column);
        }
        consumer.accept(rs);
        return true;
    }

    private Schema buildValueSchema(Schema idSchema) {
        final Schema afterSchema = SchemaBuilder.struct().name("after")
                .field("id", idSchema)
                .field("data", Schema.OPTIONAL_STRING_SCHEMA)
                .build();
        final Schema sourceSchema = SchemaBuilder.struct().name("source")
                .field(AbstractSourceInfo.DATABASE_NAME_KEY, Schema.STRING_SCHEMA)
                .field(AbstractSourceInfo.SCHEMA_NAME_KEY, Schema.STRING_SCHEMA)
                .field(AbstractSourceInfo.TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                .build();
        return SchemaBuilder.struct().name("envelope")
                .field(Envelope.FieldName.AFTER, afterSchema)
                .field(Envelope.FieldName.SOURCE, sourceSchema)
                .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                .build();
    }
}
