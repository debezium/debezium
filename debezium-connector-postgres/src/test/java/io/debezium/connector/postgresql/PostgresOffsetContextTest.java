/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TestTransactionMetadataFactory;

/**
 * @author vjuranek
 */
public class PostgresOffsetContextTest {

    private PostgresConnectorConfig connectorConfig;
    private OffsetContext.Loader offsetLoader;

    @BeforeEach
    void beforeEach() throws Exception {
        this.connectorConfig = new PostgresConnectorConfig(TestHelper.defaultConfig().build());
        this.offsetLoader = new PostgresOffsetContext.Loader(this.connectorConfig);
    }

    @Test
    @FixFor("DBZ-5070")
    public void shouldNotResetLsnWhenLastCommitLsnIsNull() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);
        offsetValues.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, null);

        final PostgresOffsetContext offsetContext = (PostgresOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.lsn()).isEqualTo(Lsn.valueOf(12345L));
    }

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldUseTransactionContextFromTransactionMetadataFactory() throws Exception {
        final PostgresConnectorConfig config = new PostgresConnectorConfig(
                TestTransactionMetadataFactory.configure(TestHelper.defaultConfig()).build());
        final PostgresOffsetContext.Loader loader = new PostgresOffsetContext.Loader(config);

        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);

        final PostgresOffsetContext offsetContext = loader.load(offsetValues);
        TestTransactionMetadataFactory.assertContextRoundTrip(
                offsetContext.getTransactionContext(),
                tx -> offsetContext.getOffset(),
                offset -> loader.load(offset).getTransactionContext());
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldNotTellALastCommitLsnInTheSequenceBeforeTheFirstCommit() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, 12000L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);

        final PostgresOffsetContext offsetContext = (PostgresOffsetContext) offsetLoader.load(offsetValues);

        assertThat(offsetContext.lastCommitLsn()).isEqualTo(Lsn.valueOf(12000L));
        assertThat(offsetContext.getSourceInfo().getString(SourceInfo.SEQUENCE_KEY)).isEqualTo("[null,\"12345\",\"0\"]");
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellTheStoredLastCommitLsnInTheSequence() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, 12100L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);

        final PostgresOffsetContext offsetContext = (PostgresOffsetContext) offsetLoader.load(offsetValues);

        assertThat(offsetContext.getSourceInfo().getString(SourceInfo.SEQUENCE_KEY)).isEqualTo("[\"12100\",\"12345\",\"0\"]");
    }
}
