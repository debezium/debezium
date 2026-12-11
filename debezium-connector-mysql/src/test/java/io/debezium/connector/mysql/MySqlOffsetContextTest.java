/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.SnapshotRecord;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.txmetadata.TestTransactionMetadataFactory;

/**
 * Unit tests for {@link MySqlOffsetContext} and its {@link MySqlOffsetContext.Loader}.
 */
public class MySqlOffsetContextTest {

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldUseTransactionContextFromTransactionMetadataFactory() {
        final MySqlConnectorConfig config = new MySqlConnectorConfig(
                TestTransactionMetadataFactory.configure(Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "server"))
                        .build());

        final MySqlOffsetContext offsetContext = MySqlOffsetContext.initial(config);
        final MySqlOffsetContext.Loader loader = new MySqlOffsetContext.Loader(config);

        TestTransactionMetadataFactory.assertContextRoundTrip(
                offsetContext.getTransactionContext(),
                tx -> offsetContext.getOffset(),
                offset -> loader.load(offset).getTransactionContext());
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellTheSameEventPositionWhenTheEventIsReadAgain() {
        final MySqlConnectorConfig config = new MySqlConnectorConfig(Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "server")
                .build());

        // The third row of an event in a transaction that starts at 154.
        final MySqlOffsetContext offsetContext = MySqlOffsetContext.initial(config);
        offsetContext.setBinlogStartPoint("mysql-bin.000003", 154L);
        offsetContext.setEventPosition(500L, 100L);
        offsetContext.setRowNumber(2, 4);
        assertThat(offsetContext.getEventPosition()).contains("binlog1:file=mysql-bin.000003;pos=500;row=2");

        // After a restart from the offset stored before that row, the connector reads the event again.
        final MySqlOffsetContext restarted = new MySqlOffsetContext.Loader(config).load(offsetContext.getOffset());
        restarted.setEventPosition(500L, 100L);
        restarted.setRowNumber(2, 4);
        assertThat(restarted.getEventPosition()).isEqualTo(offsetContext.getEventPosition());

        // With GTIDs, the GTID of the transaction is part of the position.
        restarted.startGtid("3e11fa47-71ca-11e1-9e33-c80aa9429562:5", "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5");
        assertThat(restarted.getEventPosition())
                .contains("binlog1:gtid=3e11fa47-71ca-11e1-9e33-c80aa9429562:5;file=mysql-bin.000003;pos=500;row=2");

        // A snapshot read has no position.
        restarted.markSnapshotRecord(SnapshotRecord.TRUE);
        assertThat(restarted.getEventPosition()).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellNoEventPositionWhenTheBinlogReportsNoPositions() {
        final MySqlConnectorConfig config = new MySqlConnectorConfig(Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "server")
                .build());

        // A binary log that reports the position of every event as 0, like the InnoDB-based one of MariaDB.
        final MySqlOffsetContext offsetContext = MySqlOffsetContext.initial(config);
        offsetContext.setBinlogStartPoint("binlog-000000.ibb", 0L);
        offsetContext.startGtid("0-1-5", "0-1-5");
        offsetContext.setEventPosition(0L, 0L);
        offsetContext.setRowNumber(1, 4);
        assertThat(offsetContext.getEventPosition()).isEmpty();
    }
}
