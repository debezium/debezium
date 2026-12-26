/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.oracle.OracleConnectorConfig.ConnectorAdapter;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerOracleOffsetContextLoader;
import io.debezium.connector.oracle.logminer.unbuffered.UnbufferedLogMinerOracleOffsetContextLoader;
import io.debezium.connector.oracle.olr.OpenLogReplicatorOracleOffsetContextLoader;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TestTransactionMetadataFactory;
import io.debezium.relational.TableId;

/**
 * Unit test that validates the behavior of the {@link OracleOffsetContext} and its friends.
 *
 * @author Chris Cranford
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.ANY_LOGMINER, reason = "Only applies to LogMiner")
public class OracleOffsetContextTest {

    private static final String TRANSACTION_ID = "0a001b00c4010000";

    private OracleConnectorConfig connectorConfig;
    private OffsetContext.Loader offsetLoader;

    @BeforeEach
    void beforeEach() throws Exception {
        this.connectorConfig = new OracleConnectorConfig(TestHelper.defaultConfig().build());
        this.offsetLoader = connectorConfig.getAdapter().getOffsetContextLoader();
    }

    @Test
    @FixFor({ "DBZ-2994", "DBZ-5245" })
    public void shouldReadScnAndCommitScnAsLongValues() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, 12345L);
        offsetValues.put(SourceInfo.COMMIT_SCN_KEY, 23456L);

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.getScn()).isEqualTo(Scn.valueOf("12345"));
        if (TestHelper.isBufferedLogMiner()) {
            assertThat(offsetContext.getCommitScn().getMaxCheckpointScn()).isEqualTo(Scn.valueOf("23456"));
        }
    }

    @Test
    @FixFor({ "DBZ-2994", "DBZ-5245" })
    public void shouldReadScnAndCommitScnAsStringValues() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, "12345");
        offsetValues.put(SourceInfo.COMMIT_SCN_KEY, "23456");

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.getScn()).isEqualTo(Scn.valueOf("12345"));
        if (TestHelper.isBufferedLogMiner()) {
            assertThat(offsetContext.getCommitScn().getMaxCheckpointScn()).isEqualTo(Scn.valueOf("23456"));
        }
    }

    @Test
    @FixFor({ "DBZ-2994", "DBZ-5245" })
    public void shouldHandleNullScnAndCommitScnValues() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, null);
        offsetValues.put(SourceInfo.COMMIT_SCN_KEY, null);

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.getScn()).isNull();
        assertThat(offsetContext.getCommitScn().getMaxCheckpointScn()).isEqualTo(Scn.NULL);
    }

    @Test
    @FixFor({ "DBZ-4937", "DBZ-5245" })
    public void shouldCorrectlySerializeOffsetsWithSnapshotBasedKeysFromOlderOffsets() throws Exception {
        // Offsets from Debezium 1.8
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, "745688898023");
        offsetValues.put(SourceInfo.COMMIT_SCN_KEY, "745688898024");
        offsetValues.put("transaction_id", null);

        OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);

        // Write values out as Debezium 1.9
        Map<String, ?> writeValues = offsetContext.getOffset();
        assertThat(writeValues.get(SourceInfo.SCN_KEY)).isEqualTo("745688898023");
        assertThat(writeValues.get(SourceInfo.COMMIT_SCN_KEY)).isEqualTo("745688898024:1:");
        assertThat(writeValues.get(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY)).isNull();
        assertThat(writeValues.get(OracleOffsetContext.SNAPSHOT_SCN_KEY)).isNull();

        // Simulate reloading of Debezium 1.9 values
        offsetContext = (OracleOffsetContext) offsetLoader.load(writeValues);

        // Write values out as Debezium 1.9
        writeValues = offsetContext.getOffset();
        assertThat(writeValues.get(SourceInfo.SCN_KEY)).isEqualTo("745688898023");
        assertThat(writeValues.get(SourceInfo.COMMIT_SCN_KEY)).isEqualTo("745688898024:1:");
        assertThat(writeValues.get(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY)).isNull();
        assertThat(writeValues.get(OracleOffsetContext.SNAPSHOT_SCN_KEY)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#2779")
    public void shouldWriteSnapshotPendingTransactionsToStreamingOffsets() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, "90");
        offsetValues.put(OracleOffsetContext.SNAPSHOT_SCN_KEY, "100");
        offsetValues.put(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY, "0a001100e1040000:91,0b000200f2050000:95");

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);

        final Map<String, ?> writeValues = offsetContext.getOffset();
        assertThat(writeValues.get(SourceInfo.SNAPSHOT_KEY)).isNull();
        assertThat(OracleOffsetContext.loadSnapshotPendingTransactions(writeValues)).containsOnly(
                Map.entry("0a001100e1040000", Scn.valueOf(91)),
                Map.entry("0b000200f2050000", Scn.valueOf(95)));
    }

    @Test
    @FixFor("debezium/dbz#2779")
    public void shouldRemoveSnapshotPendingTransactionsOnceScnReachesSnapshotScn() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, "90");
        offsetValues.put(OracleOffsetContext.SNAPSHOT_SCN_KEY, "100");
        offsetValues.put(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY, "0a001100e1040000:91,0b000200f2050000:95");

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);

        // Past the start of both transactions, but events older than the snapshot SCN can still be read
        offsetContext.setScn(Scn.valueOf(99));
        offsetContext.removeSnapshotPendingTransactionsIfSnapshotScnReached();
        assertThat(offsetContext.getSnapshotPendingTransactions()).hasSize(2);
        assertThat(offsetContext.getOffset().get(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY)).isNotNull();

        offsetContext.setScn(Scn.valueOf(100));
        offsetContext.removeSnapshotPendingTransactionsIfSnapshotScnReached();
        assertThat(offsetContext.getSnapshotPendingTransactions()).isEmpty();
        assertThat(offsetContext.getOffset().get(OracleOffsetContext.SNAPSHOT_PENDING_TRANSACTIONS_KEY)).isNull();
        assertThat(offsetContext.getOffset().get(OracleOffsetContext.SNAPSHOT_SCN_KEY)).isEqualTo("100");
    }

    @Test
    @FixFor({ "DBZ-8924" })
    @SkipWhenAdapterNameIsNot(SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_UNBUFFERED)
    public void shouldCorrectlyDeserializeTransactionDetails() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.SCN_KEY, 12345L);
        offsetValues.put(SourceInfo.COMMIT_SCN_KEY, 23456L);
        offsetValues.put(SourceInfo.TXID_KEY, "123");
        offsetValues.put(SourceInfo.TXSEQ_KEY, 98765L);

        final OracleOffsetContext offsetContext = (OracleOffsetContext) offsetLoader.load(offsetValues);

        assertThat(offsetContext.getScn()).isEqualTo(Scn.valueOf("12345"));
        assertThat(offsetContext.getCommitScn().getMaxCheckpointScn()).isEqualTo(Scn.valueOf("23456"));
        assertThat(offsetContext.getTransactionId()).isEqualTo("123");
        assertThat(offsetContext.getTransactionSequence()).isEqualTo(98765L);
    }

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldUseTransactionContextFromTransactionMetadataFactory() throws Exception {
        final OracleConnectorConfig config = new OracleConnectorConfig(
                TestTransactionMetadataFactory.configure(TestHelper.defaultConfig()).build());

        final List<OffsetContext.Loader<OracleOffsetContext>> loaders = List.of(
                new BufferedLogMinerOracleOffsetContextLoader(config),
                new UnbufferedLogMinerOracleOffsetContextLoader(config),
                new OpenLogReplicatorOracleOffsetContextLoader(config));

        for (OffsetContext.Loader<OracleOffsetContext> loader : loaders) {
            final Map<String, Object> offsetValues = new HashMap<>();
            offsetValues.put(SourceInfo.SCN_KEY, "12345");
            offsetValues.put(SourceInfo.COMMIT_SCN_KEY, "23456");

            final OracleOffsetContext offsetContext = loader.load(offsetValues);
            TestTransactionMetadataFactory.assertContextRoundTrip(
                    offsetContext.getTransactionContext(),
                    tx -> offsetContext.getOffset(),
                    offset -> loader.load(offset).getTransactionContext());
        }
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellTheSameLogMinerSequenceWhenTheEventIsReadAgain() {
        for (ConnectorAdapter adapter : List.of(ConnectorAdapter.LOG_MINER, ConnectorAdapter.LOG_MINER_UNBUFFERED)) {
            final OffsetContext.Loader<OracleOffsetContext> loader = offsetLoaderFor(adapter);

            // The connector stores the offset of the first event of a transaction, then sends the second one
            final OracleOffsetContext offsetContext = loader.load(Map.of(SourceInfo.SCN_KEY, "100"));
            setLogMinerEvent(offsetContext, 1L);
            final Map<String, ?> storedOffset = offsetContext.getOffset();
            final String firstPosition = sequence(offsetContext);
            setLogMinerEvent(offsetContext, 2L);
            assertThat(sequence(offsetContext)).isNotEqualTo(firstPosition).isEqualTo("[\"200\",\"" + TRANSACTION_ID + "\",\"2\"]");

            // After a restart from the stored offset, mining resumes from another low watermark and reads the second event again
            final OracleOffsetContext restarted = loader.load(storedOffset);
            restarted.setScn(Scn.valueOf(90));
            setLogMinerEvent(restarted, 2L);
            assertThat(sequence(restarted)).isEqualTo(sequence(offsetContext));

            // Without the commit SCN of the event's transaction there is no sequence, and a snapshot read has none
            restarted.setEventCommitScn(Scn.NULL);
            assertThat(sequence(restarted)).isNull();
            setLogMinerEvent(restarted, 2L);
            restarted.markSnapshotRecord(SnapshotRecord.TRUE);
            assertThat(sequence(restarted)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3277")
    public void shouldTellTheSameOpenLogReplicatorSequenceWhenTheEventIsReadAgain() {
        final OffsetContext.Loader<OracleOffsetContext> loader = offsetLoaderFor(ConnectorAdapter.OLR);

        // The connector stores the offset of the first change of a transaction, then sends the second one
        final OracleOffsetContext offsetContext = loader.load(Map.of(SourceInfo.SCN_KEY, "100"));
        setOpenLogReplicatorEvent(offsetContext, 1L);
        final Map<String, ?> storedOffset = offsetContext.getOffset();
        final String firstPosition = sequence(offsetContext);
        setOpenLogReplicatorEvent(offsetContext, 2L);
        assertThat(sequence(offsetContext)).isNotEqualTo(firstPosition).isEqualTo("[\"200\",\"2\",\"" + TRANSACTION_ID + "\"]");

        // After a restart from the stored offset, the connector reads the transaction again and sends the second change
        final OracleOffsetContext restarted = loader.load(storedOffset);
        setOpenLogReplicatorEvent(restarted, 2L);
        assertThat(sequence(restarted)).isEqualTo(sequence(offsetContext));
    }

    private static OffsetContext.Loader<OracleOffsetContext> offsetLoaderFor(ConnectorAdapter adapter) {
        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, adapter.getValue())
                .build());
        return config.getAdapter().getOffsetContextLoader();
    }

    private static String sequence(OracleOffsetContext offsetContext) {
        // The source of a change event has the table of the change
        offsetContext.event(new TableId("ORCLPDB1", "DEBEZIUM", "CUSTOMER"), Instant.EPOCH);
        return offsetContext.getSourceInfo().getString(SourceInfo.SEQUENCE_KEY);
    }

    private static void setLogMinerEvent(OracleOffsetContext offsetContext, long sequence) {
        offsetContext.setEventCommitScn(Scn.valueOf(200));
        offsetContext.setTransactionId(TRANSACTION_ID);
        offsetContext.setTransactionSequence(sequence);
    }

    private static void setOpenLogReplicatorEvent(OracleOffsetContext offsetContext, long index) {
        offsetContext.setScn(Scn.valueOf(200));
        offsetContext.setScnIndex(index);
        offsetContext.setTransactionId(TRANSACTION_ID);
    }
}
