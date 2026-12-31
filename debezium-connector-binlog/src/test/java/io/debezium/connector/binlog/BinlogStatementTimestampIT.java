/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.data.Envelope;
import io.debezium.doc.FixFor;

public abstract class BinlogStatementTimestampIT<C extends SourceConnector> extends AbstractBinlogConnectorIT<C> {

    private static final Path SCHEMA_HISTORY_PATH = Files.createTestingPath("file-schema-history-statement-ts.txt").toAbsolutePath();
    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("statement_ts", "empty")
            .withDbHistoryPath(SCHEMA_HISTORY_PATH);

    @BeforeEach
    void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    @Test
    @FixFor("debezium/dbz#3309")
    void shouldSetStatementTimestampOnlyForStreamingEvents() throws InterruptedException {
        final String topic = DATABASE.topicForTable("t");
        executeStatements(DATABASE.getDatabaseName(), "CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1)");

        start(getConnectorClass(), DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.INITIAL)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, true)
                .build());

        SourceRecords records = consumeRecordsByTopicUntil((count, record) -> topic.equals(record.topic()));
        assertThat(statementTimestamp(records.recordsForTopic(topic).get(0))).isNull();
        List<SourceRecord> snapshotDdl = records.ddlRecordsForDatabase(DATABASE.getDatabaseName());
        assertThat(snapshotDdl).isNotEmpty();
        snapshotDdl.forEach(ddl -> assertThat(statementTimestamp(ddl)).isNull());

        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());

        // SET TIMESTAMP sets the statement start time that MySQL and MariaDB write to the binlog event header
        executeStatements(DATABASE.getDatabaseName(), "SET TIMESTAMP = 1700000000", "INSERT INTO t VALUES (2)",
                "SET TIMESTAMP = 1700000100", "ALTER TABLE t ADD COLUMN c INT",
                "BEGIN", "SET TIMESTAMP = 1700000200", "INSERT INTO t (id) VALUES (3)",
                "SET TIMESTAMP = 1700000300", "INSERT INTO t (id) VALUES (4)", "COMMIT");

        records = consumeRecordsByTopic(4);
        List<SourceRecord> rows = records.recordsForTopic(topic);
        assertThat(rows).extracting(BinlogStatementTimestampIT::statementTimestamp)
                .containsExactly(1_700_000_000_000L, 1_700_000_200_000L, 1_700_000_300_000L);
        assertThat(statementTimestamp(records.ddlRecordsForDatabase(DATABASE.getDatabaseName()).get(0))).isEqualTo(1_700_000_100_000L);
    }

    private static Long statementTimestamp(SourceRecord record) {
        return ((Struct) record.value()).getStruct(Envelope.FieldName.SOURCE).getInt64(BinlogSourceInfo.STATEMENT_TIMESTAMP_KEY);
    }
}
