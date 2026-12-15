/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.SnapshotRecord;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaFactory;

public class SourceInfoTest {

    private SourceInfo source;

    @BeforeEach
    public void beforeEach() {
        final SqlServerConnectorConfig connectorConfig = new SqlServerConnectorConfig(
                Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "serverX")
                        .build());
        source = new SourceInfo(connectorConfig);
        source.setChangeLsn(Lsn.valueOf(new byte[]{ 0x01 }));
        source.setCommitLsn(Lsn.valueOf(new byte[]{ 0x02 }));
        source.setSnapshot(SnapshotRecord.TRUE);
        source.setSourceTime(Instant.ofEpochMilli(3000));
        source.setTableId(new TableId("c", "s", "t"));
        source.setEventSerialNo(30L);
    }

    @Test
    void versionIsPresent() {
        assertThat(source.struct().getString(SourceInfo.DEBEZIUM_VERSION_KEY)).isEqualTo(Module.version());
    }

    @Test
    void connectorIsPresent() {
        assertThat(source.struct().getString(SourceInfo.DEBEZIUM_CONNECTOR_KEY)).isEqualTo(Module.name());
    }

    @Test
    void serverNameIsPresent() {
        assertThat(source.struct().getString(SourceInfo.SERVER_NAME_KEY)).isEqualTo("serverX");
    }

    @Test
    void changeLsnIsPresent() {
        assertThat(source.struct().getString(SourceInfo.CHANGE_LSN_KEY)).isEqualTo(Lsn.valueOf(new byte[]{ 0x01 }).toString());
    }

    @Test
    void commitLsnIsPresent() {
        assertThat(source.struct().getString(SourceInfo.COMMIT_LSN_KEY)).isEqualTo(Lsn.valueOf(new byte[]{ 0x02 }).toString());
    }

    @Test
    void eventSerialNoIsPresent() {
        assertThat(source.struct().getInt64(SourceInfo.EVENT_SERIAL_NO_KEY)).isEqualTo(30L);
    }

    @Test
    @FixFor("dbz#3284")
    void commandIdIsPresent() {
        source.setCommandId(6);

        assertThat(source.getCommandId()).isEqualTo(6);
        assertThat(source.struct().getInt32(SourceInfo.COMMAND_ID_KEY)).isEqualTo(6);
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void sequenceHasTheCommitLsnTheCommandIdTheChangeLsnAndTheEventSerialNo() {
        source.setSnapshot(SnapshotRecord.FALSE);
        source.setCommitLsn(Lsn.valueOf("00000025:00000448:0005"));
        source.setChangeLsn(Lsn.valueOf("00000025:00000448:0003"));
        source.setCommandId(2);
        source.setEventSerialNo(1L);

        assertThat(source.struct().getString(SourceInfo.SEQUENCE_KEY))
                .isEqualTo("[\"00000025:00000448:0005\",\"2\",\"00000025:00000448:0003\",\"1\"]");
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void sequenceHasNoCommandIdWhenTheConnectorDoesNotReadIt() {
        source.setSnapshot(SnapshotRecord.FALSE);
        source.setCommitLsn(Lsn.valueOf("00000025:00000448:0005"));
        source.setChangeLsn(Lsn.valueOf("00000025:00000448:0003"));
        source.setEventSerialNo(2L);

        assertThat(source.struct().getString(SourceInfo.SEQUENCE_KEY))
                .isEqualTo("[\"00000025:00000448:0005\",null,\"00000025:00000448:0003\",\"2\"]");
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void eventThatASnapshotReadsHasNoSequence() {
        assertThat(source.struct().getString(SourceInfo.SEQUENCE_KEY)).isNull();
    }

    @Test
    void snapshotIsPresent() {
        assertThat(source.struct().getString(SourceInfo.SNAPSHOT_KEY)).isEqualTo("true");
    }

    @Test
    void timestampIsPresent() {
        assertThat(source.struct().getInt64(SourceInfo.TIMESTAMP_KEY)).isEqualTo(3000);
    }

    @Test
    void tableIdIsPresent() {
        assertThat(source.struct().getString(SourceInfo.DATABASE_NAME_KEY)).isEqualTo("c");
        assertThat(source.struct().getString(SourceInfo.SCHEMA_NAME_KEY)).isEqualTo("s");
        assertThat(source.struct().getString(SourceInfo.TABLE_NAME_KEY)).isEqualTo("t");
    }

    @Test
    void schemaIsCorrect() {
        final Schema schema = SchemaBuilder.struct()
                .name("io.debezium.connector.sqlserver.Source")
                .version(SchemaFactory.SOURCE_INFO_DEFAULT_SCHEMA_VERSION)
                .field("version", Schema.STRING_SCHEMA)
                .field("connector", Schema.STRING_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("ts_ms", Schema.INT64_SCHEMA)
                .field("snapshot", SchemaFactory.get().snapshotRecordSchema())
                .field("db", Schema.STRING_SCHEMA)
                .field("sequence", Schema.OPTIONAL_STRING_SCHEMA)
                .field("ts_us", Schema.OPTIONAL_INT64_SCHEMA)
                .field("ts_ns", Schema.OPTIONAL_INT64_SCHEMA)
                .field("schema", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA)
                .field("change_lsn", Schema.OPTIONAL_STRING_SCHEMA)
                .field("commit_lsn", Schema.OPTIONAL_STRING_SCHEMA)
                .field("event_serial_no", Schema.OPTIONAL_INT64_SCHEMA)
                .field("command_id", Schema.OPTIONAL_INT32_SCHEMA)
                .build();

        assertThat(source.struct().schema()).isEqualTo(schema);
    }
}
