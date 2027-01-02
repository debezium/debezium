/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.xstream;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.ConnectorAdapter;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.SourceInfo;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * Unit tests for the {@link XStreamAdapter} class.
 */
public class XStreamAdapterTest {

    // Two row LCRs of one transaction: commit SCN 0x22cfee, SCN 0x22cfed, sequences 5 and 6
    private static final String FIRST_POSITION = "000000000022cfee0000000100000001000000000022cfed000000050000000102";
    private static final String SECOND_POSITION = "000000000022cfee0000000100000001000000000022cfed000000060000000102";

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellTheSameSequenceWhenTheEventIsReadAgain() {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(TestHelper.defaultConfig()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, ConnectorAdapter.XSTREAM.getValue())
                .build());
        final XStreamOracleOffsetContextLoader loader = new XStreamOracleOffsetContextLoader(connectorConfig);

        // The connector stores the offset of the first change of a transaction, then sends the second one
        final OracleOffsetContext offsetContext = loader.load(Map.of(SourceInfo.LCR_POSITION_KEY, FIRST_POSITION));
        final Map<String, ?> storedOffset = offsetContext.getOffset();
        assertThat(sequence(offsetContext)).isEqualTo("[\"" + FIRST_POSITION + "\"]");
        offsetContext.setLcrPosition(SECOND_POSITION);
        assertThat(sequence(offsetContext)).isEqualTo("[\"" + SECOND_POSITION + "\"]");

        // After a restart from the stored offset, the connector sends the second change again
        final OracleOffsetContext restarted = loader.load(storedOffset);
        restarted.setLcrPosition(SECOND_POSITION);
        assertThat(sequence(restarted)).isEqualTo(sequence(offsetContext));
    }

    private static String sequence(OracleOffsetContext offsetContext) {
        // The source of a change event has the table of the change
        offsetContext.event(new TableId("ORCLPDB1", "DEBEZIUM", "CUSTOMER"), Instant.EPOCH);
        return offsetContext.getSourceInfo().getString(SourceInfo.SEQUENCE_KEY);
    }
}
