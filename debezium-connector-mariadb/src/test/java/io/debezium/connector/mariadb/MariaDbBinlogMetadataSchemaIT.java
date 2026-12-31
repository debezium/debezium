/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogMetadataBasedSchemaIT;
import io.debezium.doc.FixFor;

/**
 * MariaDB integration test for the binlog-metadata-based schema mode (debezium/dbz#978). MariaDB 10.5+
 * exposes {@code binlog_row_metadata} and emits the same FULL {@code TABLE_MAP} metadata as MySQL 8.0+,
 * so the shared logic applies unchanged.
 */
public class MariaDbBinlogMetadataSchemaIT extends BinlogMetadataBasedSchemaIT<MariaDbConnector> implements MariaDbCommon {

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @FixFor("debezium/dbz#3343")
    public void shouldStreamColumnsWithCompressedAttribute(boolean metadataBasedSchema) throws Exception {
        start(getConnectorClass(), metadataModeConfig()
                .with(BinlogConnectorConfig.BINLOG_METADATA_BASED_SCHEMA, metadataBasedSchema)
                .build());
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

        // The DDL statement with the COMPRESSED attribute is parsed while streaming. The compressed columns must not
        // shift the charsets of the columns after them: the 'é' in the latin1 column is the single byte 0xE9, which is
        // not valid UTF-8.
        executeStatements(DATABASE.getDatabaseName(),
                "CREATE TABLE compressed (id INT PRIMARY KEY, note TEXT COMPRESSED CHARACTER SET utf8mb4, "
                        + "code VARCHAR(10) COMPRESSED CHARACTER SET utf8mb4, name_latin1 VARCHAR(10) CHARACTER SET latin1, "
                        + "data BLOB COMPRESSED)",
                "INSERT INTO compressed VALUES (1, 'メモ', 'コード', 'café', X'00FF')");

        final List<SourceRecord> records = consumeTable("compressed", 1);
        assertThat(records).hasSize(1);
        final Struct after = afterOf(records.get(0));
        assertThat(after.getString("note")).isEqualTo("メモ");
        assertThat(after.getString("code")).isEqualTo("コード");
        assertThat(after.getString("name_latin1")).isEqualTo("café");
        assertThat(after.getBytes("data")).isEqualTo(new byte[]{ 0x00, (byte) 0xFF });
    }

    @Test
    @FixFor("debezium/dbz#3343")
    public void shouldKeepCharsetsOfColumnsAfterCompressedColumns() throws Exception {
        // The table exists before the connector starts, so no DDL statement is parsed while streaming, and the streamed
        // schema comes from the TABLE_MAP metadata alone
        executeStatements(DATABASE.getDatabaseName(),
                "CREATE TABLE compressed_existing (id INT PRIMARY KEY, note TEXT COMPRESSED CHARACTER SET utf8mb4, "
                        + "code VARCHAR(10) COMPRESSED CHARACTER SET utf8mb4, name_latin1 VARCHAR(10) CHARACTER SET latin1)");
        start(getConnectorClass(), metadataModeConfig().build());
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

        executeStatements(DATABASE.getDatabaseName(), "INSERT INTO compressed_existing VALUES (1, 'メモ', 'コード', 'café')");

        final List<SourceRecord> records = consumeTable("compressed_existing", 1);
        assertThat(records).hasSize(1);
        final Struct after = afterOf(records.get(0));
        assertThat(after.getString("note")).isEqualTo("メモ");
        assertThat(after.getString("code")).isEqualTo("コード");
        assertThat(after.getString("name_latin1")).isEqualTo("café");
    }
}
