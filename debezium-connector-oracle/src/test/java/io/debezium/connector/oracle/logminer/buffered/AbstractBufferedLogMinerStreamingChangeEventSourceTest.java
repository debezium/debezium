/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static io.debezium.config.CommonConnectorConfig.DEFAULT_MAX_BATCH_SIZE;
import static io.debezium.config.CommonConnectorConfig.DEFAULT_MAX_QUEUE_SIZE;
import static io.debezium.config.CommonConnectorConfig.DEFAULT_POLL_DISPATCH_INTERVAL_MILLIS;
import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.base.DefaultQueueProvider;
import io.debezium.connector.oracle.CommitScn;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleDefaultValueConverter;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.OracleTaskContext;
import io.debezium.connector.oracle.OracleValueConverters;
import io.debezium.connector.oracle.RedoThreadState;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.SourceInfo;
import io.debezium.connector.oracle.StreamingAdapter.TableNameCaseSensitivity;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.connector.oracle.jdbc.StandardOracleConnectionFactory;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerStreamingChangeEventSource.ProcessResult;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.connector.oracle.logminer.parser.DmlParserException;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.data.Envelope.Operation;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.relational.Attribute;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.schema.SchemaTopicNamingStrategy;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;

import ch.qos.logback.classic.Level;
import oracle.sql.CharacterSet;

/**
 * Abstract class implementation for all unit tests for {@link BufferedLogMinerStreamingChangeEventSource}.
 *
 * @author Chris Cranford
 */
public abstract class AbstractBufferedLogMinerStreamingChangeEventSourceTest extends AbstractAsyncEngineConnectorTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractBufferedLogMinerStreamingChangeEventSourceTest.class);

    // The catalog of the mocked event rows and relational model, independent of the database the suite runs against
    private static final String CATALOG_NAME = "ORCLPDB1";
    private static final String TRANSACTION_ID_1 = "1234567890";
    private static final String TRANSACTION_ID_2 = "9876543210";
    private static final String TRANSACTION_ID_3 = "9880212345";
    private static final String PARTIAL_TXN_ID_FULL = "0e001c0012345678";
    private static final String PARTIAL_TXN_ID_PARTIAL = "0e001c00ffffffff";
    private static final String PARTIAL_TXN_ID_OTHER = "0f001d0087654321";
    private static final String PARTIAL_TXN_ID_SAME_PREFIX = "0e001c0087654321";
    private static final byte[] XID_1 = new byte[]{ 1, 2, 3, 4, 5, 6, 7, 8 };
    private static final byte[] XID_2 = new byte[]{ 8, 7, 6, 5, 4, 3, 2, 1 };
    private static final String ORA_00310 = "ORA-00310: archived log contains sequence 10; sequence 11 required";
    private static final String ZERO_TXN_ID = "0000000000000000";

    private static final String DATABASE_INCARNATION = "1920977:2026-01-01 10:00:00";
    private static final OracleConnection.PdbIncarnation PDB_INCARNATION = new OracleConnection.PdbIncarnation("0:2026-01-01 10:00:00", null);
    private static final String INCARNATION = PDB_INCARNATION.appendTo(DATABASE_INCARNATION);

    protected ChangeEventSourceContext context;
    protected EventDispatcher<OraclePartition, TableId> dispatcher;
    protected OracleDatabaseSchema schema;
    protected LogMinerStreamingChangeEventSourceMetrics metrics;
    protected OraclePartition partition;
    protected OracleOffsetContext offsetContext;
    protected OracleConnectionFactory connectionFactory;

    @BeforeEach
    @SuppressWarnings({ "unchecked" })
    public void before() throws Exception {
        this.context = Mockito.mock(ChangeEventSourceContext.class);
        Mockito.when(this.context.isRunning()).thenReturn(true);

        this.dispatcher = (EventDispatcher<OraclePartition, TableId>) Mockito.mock(EventDispatcher.class);
        this.partition = Mockito.mock(OraclePartition.class);
        this.offsetContext = Mockito.mock(OracleOffsetContext.class);
        final CommitScn commitScn = CommitScn.valueOf((String) null);
        Mockito.when(this.offsetContext.getCommitScn()).thenReturn(commitScn);
        Mockito.when(this.offsetContext.getSnapshotScn()).thenReturn(Scn.valueOf("1"));
        this.connectionFactory = createOracleConnectionFactory(false);
        this.schema = createOracleDatabaseSchema();
        this.metrics = createMetrics(schema);
    }

    @AfterEach
    void after() {
        if (schema != null) {
            try {
                schema.close();
            }
            finally {
                schema = null;
            }
        }
    }

    protected abstract Configuration.Builder getConfig();

    protected boolean isTransactionAbandonmentSupported() {
        return true;
    }

    @Test
    void testCacheIsEmpty() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    void testCacheIsNotEmptyWhenTransactionIsAdded() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#2683")
    public void testCacheIsEmptyWhenStartEventHasAllZeroTransactionId() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, ZERO_TXN_ID));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2683")
    public void testNoPendingTransactionWhenDeferredStartEventHasAllZeroTransactionId() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true).build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, ZERO_TXN_ID));

            assertThat(source.getPendingTransactions()).isEmpty();
        }
    }

    @Test
    @FixFor("debezium/dbz#2683")
    public void testCacheIsEmptyWhenEventHasAllZeroTransactionId() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, ZERO_TXN_ID));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCacheIsNotEmptyWhenTransactionIsAddedAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
        }
    }

    @Test
    void testCacheIsEmptyWhenTransactionIsCommitted() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCacheIsEmptyWhenTransactionIsCommittedAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    void testCacheIsEmptyWhenTransactionIsRolledBack() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCacheIsEmptyWhenTransactionIsRolledBackAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    void testCacheIsNotEmptyWhenFirstTransactionIsRolledBack() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(5, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_1);
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCacheIsNotEmptyWhenFirstTransactionIsRolledBackAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_1);
        }
    }

    @Test
    void testCacheIsNotEmptyWhenSecondTransactionIsRolledBack() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(5, TRANSACTION_ID_2));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_2);
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCacheIsNotEmptyWhenSecondTransactionIsRolledBackAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(3, TRANSACTION_ID_2));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_2);
        }
    }

    @Test
    void testCalculateScnWhenTransactionIsCommitted() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(2L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCalculateScnWhenTransactionIsCommittedAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(1L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();
        }
    }

    @Test
    void testCalculateScnWhenFirstTransactionIsCommitted() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_2));

            source.processEvent(getCommitLogMinerEventRow(5, TRANSACTION_ID_1));
            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(3L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();

            source.processEvent(getCommitLogMinerEventRow(6, TRANSACTION_ID_2));
            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(4L).asBigInteger());
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCalculateScnWhenFirstTransactionIsCommittedAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_2));

            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));
            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(2L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();

            source.processEvent(getCommitLogMinerEventRow(4, TRANSACTION_ID_2));
            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(2L).asBigInteger());
        }
    }

    @Test
    void testCalculateScnWhenSecondTransactionIsCommitted() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getCommitLogMinerEventRow(5, TRANSACTION_ID_2));

            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(1L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testCalculateScnWhenSecondTransactionIsCommittedAndStartEventIsNotHandled() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_2));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_2));

            assertThat(metrics.getOldestScn()).isEqualTo(Scn.valueOf(1L).asBigInteger());
            assertThat(metrics.getRolledBackTransactionIds()).isEmpty();
        }
    }

    @Test
    @FixFor("DBZ-6679")
    public void testEmptyResultSetWithMineRangeAdvancesCorrectly() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final ResultSet rs = Mockito.mock(ResultSet.class);
            Mockito.when(rs.next()).thenReturn(false);

            final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
            Mockito.when(ps.executeQuery()).thenReturn(rs);

            final BufferedLogMinerStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    @FixFor({ "DBZ-6679", "debezium/dbz#3039" })
    public void testNonEmptyResultSetWithMineRangeRereadsBufferedTransactions() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, insertRow(101, XID_1));

            // The buffered transaction is re-read by the next mining step
            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    @FixFor({ "DBZ-9664", "debezium/dbz#3039" })
    public void testNonEmptyResultSetWithMineRangeAdvancesReadPositionWhenRereadTransactionsDisabled() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false).build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, insertRow(101, XID_1));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(101));
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testReadPositionIsNotAdvancedPastEldestTransactionByRowsOfOtherTransactions() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            // A later transaction's row advances the last processed SCN past the eldest transaction
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, insertRow(101, XID_1), insertRow(150, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testDeferredTransactionStartReadPositionIsNotAdvancedPastEldestTransaction() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true).build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, insertRow(101, XID_1), insertRow(150, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    @FixFor({ "debezium/dbz#2046", "debezium/dbz#3039" })
    public void testDeferredTransactionStartReadPositionAdvancesWhenRereadTransactionsDisabled() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false)
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, insertRow(101, XID_1), insertRow(150, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(149));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(150));
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testRereadOfTransactionWithoutStartDoesNotDuplicateEvents() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            // The transaction's START was not mined, e.g. it was in progress when streaming started
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1)),
                    List.of(insertRow(101, XID_1), insertRow(102, XID_1)),
                    List.of(insertRow(101, XID_1), insertRow(102, XID_1), commitRow(103, XID_1)));

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            final ProcessResult second = mock.process(first.readStartScn(), Scn.valueOf(150));
            mock.process(second.readStartScn(), Scn.valueOf(150));

            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testMiningPassCutByAnUnavailableLogIsDiscardedAndReadAgain() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1), cut(ORA_00310)),
                    List.of(insertRow(101, XID_1)));

            // Nothing of the cut pass remains, not even the transaction it added, and the read position did not move
            final ProcessResult cutResult = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(cutResult.readStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(source.getTransactionCache().getTransactionCount()).isZero();
            assertThat(source.getTransactionCache().getTransactionEvents()).isZero();

            mock.process(cutResult.readStartScn(), Scn.valueOf(150));
            assertThat(source.getTransactionCache().getTransactionCount()).isEqualTo(1);
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testMiningPassCutInABufferedTransactionDoesNotDuplicateEvents() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            // The transaction is re-read by every step, and the second step is cut after it replayed and added rows
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1)),
                    List.of(insertRow(101, XID_1), insertRow(102, XID_1), cut(ORA_00310)),
                    List.of(insertRow(101, XID_1), insertRow(102, XID_1), commitRow(103, XID_1)));

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            final ProcessResult cutResult = mock.process(first.readStartScn(), Scn.valueOf(150));
            assertThat(cutResult.readStartScn()).isEqualTo(first.readStartScn());
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);
            mock.process(cutResult.readStartScn(), Scn.valueOf(150));

            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#3177")
    public void testMiningPassWhoseQueryFailsWithAnUnavailableLogIsReadAgain() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            // LogMiner validates the logs when the query starts, so the error is raised before any row is read
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1)),
                    List.of(cut(ORA_00310)),
                    List.of(insertRow(101, XID_1), insertRow(102, XID_1)));

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(mock.isMiningPassIncomplete()).isFalse();

            // The pass is read again, in a new mining session, with what earlier passes stored left as it was
            final ProcessResult cutResult = mock.process(first.readStartScn(), Scn.valueOf(150));
            assertThat(cutResult.readStartScn()).isEqualTo(first.readStartScn());
            assertThat(mock.isMiningPassIncomplete()).isTrue();
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);

            mock.process(cutResult.readStartScn(), Scn.valueOf(150));
            assertThat(mock.isMiningPassIncomplete()).isFalse();
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(2);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "ORA-00308: cannot open archived log '/u01/app/oracle/oradata/ORCLCDB/redo02.log'",
            "ORA-01368: Redo log file header mismatch for thread 1 sequence 1611." })
    @FixFor("debezium/dbz#2813")
    public void testMiningPassFailingBecauseAMinedLogChangedIsReadAgain(String error) throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            // The log switched between collecting the logs and LogMiner reading them, at the query or during the read
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(cut(error)),
                    List.of(insertRow(101, XID_1), cut(error)),
                    List.of(insertRow(101, XID_1)));

            for (int attempt = 1; attempt <= 2; attempt++) {
                assertThat(mock.process(Scn.valueOf(100), Scn.valueOf(150)).readStartScn()).isEqualTo(Scn.valueOf(100));
                assertThat(mock.isMiningPassIncomplete()).isTrue();
                assertThat(source.getTransactionCache().getTransactionEvents()).isZero();
            }

            mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(mock.isMiningPassIncomplete()).isFalse();
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3177")
    public void testMiningPassWhoseQueryFailsWithAnotherErrorIsThrownAtOnce() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(cut("ORA-03113: end-of-file on communication channel")));

            assertThatThrownBy(() -> mock.process(Scn.valueOf(100), Scn.valueOf(150)))
                    .isInstanceOf(SQLException.class)
                    .hasMessageStartingWith("ORA-03113");
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testMiningPassCutRepeatedlyIsGivenUpAfterBoundedRetries() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final List<MinedRow> cutStep = List.of(insertRow(101, XID_1), cut(ORA_00310));
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source, cutStep, cutStep, cutStep, cutStep, cutStep);

            // Four cut passes are discarded and read again
            for (int attempt = 1; attempt <= 4; attempt++) {
                assertThat(mock.process(Scn.valueOf(100), Scn.valueOf(150)).readStartScn()).isEqualTo(Scn.valueOf(100));
                assertThat(source.getTransactionCache().getTransactionEvents()).isZero();
            }

            // The fifth consecutive cut pass is given up, with nothing of it left in the buffer
            assertThatThrownBy(() -> mock.process(Scn.valueOf(100), Scn.valueOf(150)))
                    .isInstanceOf(SQLException.class)
                    .hasMessageStartingWith("ORA-00310");
            assertThat(source.getTransactionCache().getTransactionEvents()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testMiningPassCutByAnotherErrorIsDiscardedAndThrownAtOnce() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1), cut("ORA-03113: end-of-file on communication channel")));

            assertThatThrownBy(() -> mock.process(Scn.valueOf(100), Scn.valueOf(150)))
                    .isInstanceOf(SQLException.class)
                    .hasMessageStartingWith("ORA-03113");
            assertThat(source.getTransactionCache().getTransactionEvents()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testCompletedMiningPassResetsTheCutPassCount() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false).build();
        try (var source = getChangeEventSource(config)) {
            // Cut and complete passes alternate, so no run of cut passes reaches the limit even though there are more
            final List<List<MinedRow>> steps = new ArrayList<>();
            for (int scn = 101; scn <= 106; scn++) {
                steps.add(List.of(insertRow(scn, XID_1), cut(ORA_00310)));
                steps.add(List.of(insertRow(scn, XID_1)));
            }
            @SuppressWarnings("unchecked")
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source, steps.toArray(new List[0]));

            for (int scn = 101; scn <= 106; scn++) {
                assertThat(mock.process(Scn.valueOf(scn - 1), Scn.valueOf(150)).readStartScn()).isEqualTo(Scn.valueOf(scn - 1));
                mock.process(Scn.valueOf(scn - 1), Scn.valueOf(150));
            }

            assertThat(source.getTransactionCache().getTransactionCount()).isEqualTo(1);
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(6);
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void testDeferredTransactionPromotedByADiscardedPassIsDeferredAgain() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false)
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(startRow(101, XID_1)),
                    List.of(insertRow(102, XID_1), cut(ORA_00310)),
                    List.of(insertRow(102, XID_1)));

            mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(source.getPendingTransactions()).hasSize(1);
            assertThat(source.getPendingTransactions().get(0).deferred()).isTrue();

            // The cut pass promoted the transaction; its start is not mined again, so it is deferred again
            mock.process(Scn.valueOf(101), Scn.valueOf(150));
            assertThat(source.getTransactionCache().getTransactionCount()).isZero();
            assertThat(source.getPendingTransactions()).hasSize(1);
            assertThat(source.getPendingTransactions().get(0).deferred()).isTrue();

            mock.process(Scn.valueOf(101), Scn.valueOf(150));
            assertThat(source.getPendingTransactions()).hasSize(1);
            assertThat(source.getPendingTransactions().get(0).deferred()).isFalse();
            assertThat(source.getPendingTransactions().get(0).startScn()).isEqualTo(Scn.valueOf(101));
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRereadOfCommittedTransactionsForgottenByTheProcessedCapDoesNotDuplicateEvents() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOB_ENABLED, true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX, 1)
                .build();
        try (var source = getChangeEventSource(config)) {
            // The open transaction keeps the re-read window at its start, so the two committed transactions are
            // mined again; the cap forgets the first of them when the second commits
            final byte[] xid3 = new byte[]{ 2, 4, 6, 8, 1, 3, 5, 7 };
            final List<MinedRow> rows = List.of(
                    insertRow(101, XID_1),
                    insertRow(102, XID_2), commitRow(103, XID_2),
                    insertRow(104, xid3), commitRow(105, xid3));
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source, rows, rows);

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isEqualTo(1);
            mock.process(first.readStartScn(), Scn.valueOf(150));

            // The forgotten transaction is buffered again, and discarded when its commit is recognized, so each of the
            // committed transactions is dispatched once, and only the open transaction stays buffered
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchTransactionCommittedEvent(any(), any(), any());
            assertThat(source.getTransactionCache().getTransactionCount()).isEqualTo(1);
            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testRereadWithoutLobRemembersCommittedTransactions() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOB_ENABLED, false)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, true)
                .build();
        try (var source = getChangeEventSource(config)) {
            // The open transaction keeps the re-read window at its start, so the committed transaction is mined again
            final List<MinedRow> rows = List.of(insertRow(101, XID_1), insertRow(102, XID_2), commitRow(103, XID_2));
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source, rows, rows);

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(first.readStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isEqualTo(1);

            mock.process(first.readStartScn(), Scn.valueOf(150));
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchTransactionCommittedEvent(any(), any(), any());
            assertThat(source.getTransactionCache().getTransactionCount()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testProcessedTransactionsAreForgottenWhenTheReadPositionMovesPastThem() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false)
                .build();
        try (var source = getChangeEventSource(config)) {
            // Without re-reading, the next step starts at the last row read, so only the transaction that committed
            // there can be mined again
            final byte[] xid3 = new byte[]{ 2, 4, 6, 8, 1, 3, 5, 7 };
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source,
                    insertRow(101, XID_1), insertRow(102, XID_2), commitRow(103, XID_2), insertRow(104, xid3), commitRow(105, xid3));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(105));
            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void testProcessedTransactionsAreForgottenWhenNoTransactionIsBuffered() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig().with(OracleConnectorConfig.LOB_ENABLED, true).build();
        try (var source = getChangeEventSource(config)) {
            // With nothing buffered, the next step starts at the last row read, so only the transaction that committed
            // there can be mined again
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source,
                    insertRow(101, XID_1), commitRow(102, XID_1), insertRow(103, XID_2), commitRow(104, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(104));
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testReadPositionAdvancesWhenWindowMaxAdvancesPastEldestTransaction() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, 60_000).build();
        try (var source = getChangeEventSource(config)) {
            // The first transaction is older than the window, so the window advances to the second transaction
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source,
                    insertRow(101, XID_1).at(LocalDateTime.now().minusHours(1)), insertRow(150, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(149));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(150));
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testLobRereadAfterWindowMaxAdvanceKeepsEventsOfTransactionsBeforeWindow() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOB_ENABLED, "true")
                .with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, 60_000)
                .build();
        try (var source = getChangeEventSource(config)) {
            // The first transaction is older than the window, so the re-read starts within it and returns only its
            // later rows, which must not be matched against its first events
            final LocalDateTime old = LocalDateTime.now().minusHours(1);
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, XID_1).at(old), insertRow(102, XID_1).at(old), insertRow(150, XID_2)),
                    List.of(insertRow(150, XID_2), insertRow(160, XID_1)));

            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(first.readStartScn()).isEqualTo(Scn.valueOf(149));
            mock.process(first.readStartScn(), Scn.valueOf(200));

            // The first transaction keeps its 2 earlier events and adds the new one, the second is not duplicated
            assertTransactionEvents(mock.getTransactionCache(), 4);
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testDeferredTransactionStartReadPositionIsNotAdvancedByWindowMax() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, 60_000)
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source,
                    insertRow(101, XID_1).at(LocalDateTime.now().minusHours(1)), insertRow(150, XID_2));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    @FixFor("debezium/dbz#3039")
    public void testDeferredTransactionStartRereadOfPromotedTransactionDoesNotDuplicateEvents() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true).build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            // A re-read returns the START of the promoted transaction again
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertTransactionEvents(source.getTransactionCache(), 1);

            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
            assertThat(source.getDeferredTransactionCount()).isZero();
        }
    }

    @Test
    void testAbandonOneTransaction() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);

            source.processEvent(getStartLogMinerEventRow(2, TRANSACTION_ID_1, changeTime));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_1, changeTime));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            // The next mining pass derives the offset from the cache or the checkpoint
            Mockito.verify(offsetContext, Mockito.never()).setScn(any());
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testAbandonOneTransactionAndStartEventIsNotHandled() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, changeTime));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    void testAbandonTransactionHavingAnotherOne() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);
            source.processEvent(getStartLogMinerEventRow(2, TRANSACTION_ID_1, changeTime));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_1, changeTime));
            source.processEvent(getStartLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(5, TRANSACTION_ID_2));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNotNull();
            Mockito.verify(offsetContext, Mockito.never()).setScn(any());
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testAbandonTransactionHavingAnotherOneAndStartEventIsNotHandled() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(getConfig().build())) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, changeTime));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_2));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNotNull();
        }
    }

    @Test
    @FixFor("DBZ-6355")
    public void testAbandonTransactionsUsingFallbackBasedOnChangeTime() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        // re-create some mocked objects
        this.schema.close();

        connectionFactory = createOracleConnectionFactory(true);
        schema = createOracleDatabaseSchema();
        metrics = createMetrics(schema);

        Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
        Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

        final Instant changeTime1 = Instant.now().minus(24, ChronoUnit.HOURS);
        final Instant changeTime2 = Instant.now().minus(23, ChronoUnit.HOURS);

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(2, TRANSACTION_ID_1, changeTime1));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_1, changeTime1));
            source.processEvent(getStartLogMinerEventRow(4, TRANSACTION_ID_2, changeTime2));
            source.processEvent(getInsertLogMinerEventRow(5, TRANSACTION_ID_2, changeTime2));
            source.processEvent(getStartLogMinerEventRow(6, TRANSACTION_ID_3));
            source.processEvent(getInsertLogMinerEventRow(7, TRANSACTION_ID_3));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_3)).isNotNull();
            Mockito.verify(offsetContext, Mockito.never()).setScn(any());
        }
    }

    @Test
    @FixFor("DBZ-7473")
    public void testAbandonTransactionsUsingFallbackBasedOnChangeTimeAndStartEventIsNotHandled() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        // re-create some mocked objects
        this.schema.close();

        connectionFactory = createOracleConnectionFactory(true);
        schema = createOracleDatabaseSchema();
        metrics = createMetrics(schema);

        Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
        Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

        final Instant changeTime1 = Instant.now().minus(24, ChronoUnit.HOURS);
        final Instant changeTime2 = Instant.now().minus(23, ChronoUnit.HOURS);

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, changeTime1));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_2, changeTime2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_3));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_3)).isNotNull();
        }
    }

    @Test
    @FixFor({ "debezium/dbz#1960", "debezium/dbz#2935" })
    public void testAbandonedTransactionDetailsListTablesOfRolledBackChanges() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        LogInterceptor.changeLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class.getName() + ".AbandonedDetails", Level.DEBUG);
        try (var source = getChangeEventSource(getConfig().build())) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, changeTime, "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            // A change on a second table that is rolled back to a savepoint still lists the table
            source.processEvent(getUpdateLogMinerEventRow(3, TRANSACTION_ID_1, changeTime, "TEST_TABLE2", "AAAAAAAAAAAAAAAAAC", "'update'"));
            source.processEvent(getRollbackToSavepointLogMinerEventRow(4, TRANSACTION_ID_1, changeTime, "TEST_TABLE2", "AAAAAAAAAAAAAAAAAC", "'insert'"));
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(logInterceptor.containsWarnMessage("2 tables [")).isTrue();
            assertThat(logInterceptor.containsWarnMessage("ORCLPDB1.DEBEZIUM.TEST_TABLE2")).isTrue();
        }
    }

    @Test
    @FixFor({ "DBZ-1145", "debezium/dbz#3236" })
    public void testCacheIsEmptyWhenTransactionIsRolledBackWithPartialTransactionId() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isTrue();

            source.processEvent(getRollbackLogMinerEventRow(3, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isFalse();
            // The rollback is resolved to the transaction it ends
            assertThat(metrics.getRolledBackTransactionIds()).contains(PARTIAL_TXN_ID_FULL);
        }
    }

    @Test
    @FixFor("DBZ-1145")
    public void testCacheIsNotEmptyWhenOnlyMatchingTransactionIsRolledBackWithPartialTransactionId() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL));
            source.processEvent(getStartLogMinerEventRow(3, PARTIAL_TXN_ID_OTHER));
            source.processEvent(getInsertLogMinerEventRow(4, PARTIAL_TXN_ID_OTHER));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isTrue();
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_OTHER)).isTrue();

            source.processEvent(getRollbackLogMinerEventRow(5, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isFalse();
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_OTHER)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testRollbackOfCachedTransactionRecordsCheckpointScn() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(90, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(95, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(100, TRANSACTION_ID_1, 1));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(201, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_2, 1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(offsetContext.getCommitScn().getCommitScnForRedoThread(1)).isEqualTo(Scn.valueOf(250));
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testRollbackOfTransactionNotInCacheRecordsCheckpointScn() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_1, 1));

            assertThat(offsetContext.getCommitScn().getCommitScnForRedoThread(1)).isEqualTo(Scn.valueOf(250));
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testRollbackMatchedByPrefixRecordsCheckpointScn() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL));
            source.processEvent(getRollbackLogMinerEventRow(3, PARTIAL_TXN_ID_PARTIAL, 1));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isFalse();
            assertThat(offsetContext.getCommitScn().getCommitScnForRedoThread(1)).isEqualTo(Scn.valueOf(3));
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testAlreadyHandledRollbackDoesNotMoveCheckpointScnBackward() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getRollbackLogMinerEventRow(300, TRANSACTION_ID_1, 1));
            // A rollback re-mined after a restart is older than the recorded checkpoint
            source.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_2, 1));

            assertThat(offsetContext.getCommitScn().getCommitScnForRedoThread(1)).isEqualTo(Scn.valueOf(300));
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testRollbackWithoutRedoThreadDoesNotRecordCheckpointScn() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_1, 0));

            assertThat(offsetContext.getCommitScn().getRedoThreadCommitScn(0)).isNull();
            assertThat(offsetContext.getCommitScn().getMaxCheckpointScn()).isEqualTo(Scn.NULL);
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesCache() throws Exception {
        assertOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesCache(getConfig().build());
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesCacheWithDeferredTransactionStart() throws Exception {
        assertOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesCache(getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .build());
    }

    @Test
    @FixFor("debezium/dbz#2576")
    public void testBatchDebugLoggingIncludesActiveTransactionMetadataOldestFirst() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        logInterceptor.setLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class, Level.DEBUG);
        try (var source = getChangeEventSource(getConfig().build())) {
            final ResultSet rs = Mockito.mock(ResultSet.class);
            Mockito.when(rs.next()).thenReturn(false);

            final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
            Mockito.when(ps.executeQuery()).thenReturn(rs);

            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            // The second transaction is older by SCN and must be reported first
            final Instant firstStart = Instant.parse("2024-01-01T10:00:00Z");
            final Instant secondStart = Instant.parse("2024-01-01T09:00:00Z");
            mock.processEvent(getStartLogMinerEventRow(10, TRANSACTION_ID_1, firstStart));
            mock.processEvent(getInsertLogMinerEventRow(11, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(12, TRANSACTION_ID_1));
            mock.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_2, secondStart));
            mock.processEvent(getInsertLogMinerEventRow(6, TRANSACTION_ID_2));

            mock.process(Scn.valueOf(100), Scn.valueOf(200));

            assertThat(logInterceptor.messageMatches("All active transactions: "
                    + TRANSACTION_ID_2 + " \\(startScn=5, changeTime=" + secondStart + ", userName=.*, clientId=.*, redoThread=\\d+, events=1\\), "
                    + TRANSACTION_ID_1 + " \\(startScn=10, changeTime=" + firstStart + ", userName=.*, clientId=.*, redoThread=\\d+, events=2\\)"))
                    .isTrue();
            assertThat(logInterceptor.containsMessage("All deferred transactions:")).isFalse();
        }
        finally {
            logInterceptor.setLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class, null);
        }
    }

    @Test
    @FixFor("debezium/dbz#2577")
    public void testPendingTransactionsAreOrderedOldestFirstWithEventCounts() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            // Second transaction starts first by SCN but is added after the first to prove the ordering is by SCN
            source.processEvent(getStartLogMinerEventRow(10, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(11, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(12, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(6, TRANSACTION_ID_2));

            final List<PendingTransaction> pending = source.getPendingTransactions();

            assertThat(pending).hasSize(2);
            assertThat(pending.get(0).transactionId()).isEqualTo(TRANSACTION_ID_2);
            assertThat(pending.get(0).startScn()).isEqualTo(Scn.valueOf(5));
            assertThat(pending.get(0).eventCount()).isEqualTo(1);
            assertThat(pending.get(0).deferred()).isFalse();
            assertThat(pending.get(1).transactionId()).isEqualTo(TRANSACTION_ID_1);
            assertThat(pending.get(1).startScn()).isEqualTo(Scn.valueOf(10));
            assertThat(pending.get(1).eventCount()).isEqualTo(2);
            assertThat(pending.get(1).deferred()).isFalse();

            source.processEvent(getCommitLogMinerEventRow(13, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(14, TRANSACTION_ID_2));

            assertThat(source.getPendingTransactions()).isEmpty();
        }
    }

    @Test
    @FixFor("DBZ-1145")
    public void testCacheIsNotEmptyWhenNoMatchingTransactionExistsForPartialTransactionId() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_OTHER));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_OTHER));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_OTHER)).isTrue();

            source.processEvent(getRollbackLogMinerEventRow(3, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_OTHER)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testPartialRollbackIsIgnoredWhenNoTransactionMatchesPrefix() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_OTHER));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_OTHER, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, PARTIAL_TXN_ID_OTHER, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));

            // The undo refers to a prefix that no cached transaction shares
            source.processEvent(getRollbackToSavepointLogMinerEventRow(4, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_PARTIAL)).isFalse();
            assertThat(source.getTransactionCache().getTransactionEventCount(source.getTransactionCache().getTransaction(PARTIAL_TXN_ID_OTHER))).isEqualTo(2);
            assertThat(metrics.getNumberOfPartialRollbackCount()).isZero();

            source.processEvent(getCommitLogMinerEventRow(5, PARTIAL_TXN_ID_OTHER));

            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#1960")
    public void testPartialRollbackIsAppliedWhenExactlyOneTransactionMatchesPrefix() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));

            // The undo's sequence could not be resolved, but exactly one cached transaction shares its prefix
            source.processEvent(getRollbackToSavepointLogMinerEventRow(4, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_PARTIAL)).isFalse();
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isTrue();
            assertThat(metrics.getNumberOfPartialRollbackCount()).isEqualTo(1);

            source.processEvent(getCommitLogMinerEventRow(5, PARTIAL_TXN_ID_FULL));

            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
            Mockito.verify(dispatcher, Mockito.never())
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    @Test
    @FixFor({ "debezium/dbz#1960", "debezium/dbz#3236" })
    public void testPartialRollbackIsAppliedToTheNewestOfMultipleTransactionsMatchingPrefix() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            source.processEvent(getStartLogMinerEventRow(4, PARTIAL_TXN_ID_SAME_PREFIX));
            source.processEvent(getInsertLogMinerEventRow(5, PARTIAL_TXN_ID_SAME_PREFIX, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(6, PARTIAL_TXN_ID_SAME_PREFIX, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'update'"));

            // Two cached transactions share the undo's segment and slot: the older one's end was missed, so the undo
            // belongs to the one that started last
            source.processEvent(getRollbackToSavepointLogMinerEventRow(7, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'insert'"));

            assertThat(logInterceptor.containsWarnMessage("Transaction " + PARTIAL_TXN_ID_PARTIAL + " has no sequence and 2 transactions in flight")).isTrue();
            assertThat(metrics.getAmbiguousTransactionIdCount()).isEqualTo(1);
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_PARTIAL)).isFalse();
            assertThat(source.getTransactionCache().getTransactionEventCount(source.getTransactionCache().getTransaction(PARTIAL_TXN_ID_FULL))).isEqualTo(2);
            assertThat(source.getTransactionCache().getTransactionEventCount(source.getTransactionCache().getTransaction(PARTIAL_TXN_ID_SAME_PREFIX))).isEqualTo(3);
            assertThat(metrics.getNumberOfPartialRollbackCount()).isEqualTo(1);

            source.processEvent(getCommitLogMinerEventRow(8, PARTIAL_TXN_ID_FULL));
            source.processEvent(getCommitLogMinerEventRow(9, PARTIAL_TXN_ID_SAME_PREFIX));

            Mockito.verify(dispatcher, Mockito.times(2))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testTransactionIdMatchingMultipleTransactionsIsReportedOncePerMiningPass() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        // Two transactions of the same undo segment and slot, and the id LogMiner reports without a sequence
        final byte[] older = new byte[]{ 0x0e, 0x00, 0x1c, 0x00, 1, 0, 0, 0 };
        final byte[] newer = new byte[]{ 0x0e, 0x00, 0x1c, 0x00, 2, 0, 0, 0 };
        final byte[] withoutSequence = new byte[]{ 0x0e, 0x00, 0x1c, 0x00, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff };

        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = spyWithMinedSteps(source,
                    List.of(insertRow(101, older), insertRow(102, newer), insertRow(103, withoutSequence), insertRow(104, withoutSequence)),
                    List.of(insertRow(105, withoutSequence)));

            // The older transaction stays in the buffer, so both rows match two transactions, which is reported once
            final ProcessResult first = mock.process(Scn.valueOf(100), Scn.valueOf(150));
            assertThat(metrics.getAmbiguousTransactionIdCount()).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("has no sequence and 2 transactions in flight")).hasSize(1);
            assertThat(source.getTransactionCache().getTransactionCount()).isEqualTo(2);
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(4);

            // And once more by the next mining pass
            mock.process(first.readStartScn(), Scn.valueOf(150));
            assertThat(metrics.getAmbiguousTransactionIdCount()).isEqualTo(2);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("has no sequence and 2 transactions in flight")).hasSize(2);
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testChangeWithoutSequenceIsBufferedInTheMatchingTransaction() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));

            // After a session restart, LogMiner reports the transaction's next change and its commit without a sequence
            source.processEvent(getUpdateLogMinerEventRow(3, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_PARTIAL)).isFalse();
            assertThat(source.getTransactionCache().getTransactionEventCount(source.getTransactionCache().getTransaction(PARTIAL_TXN_ID_FULL))).isEqualTo(2);

            source.processEvent(getCommitLogMinerEventRow(4, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(source.getTransactionCache().isTransactionProcessed(PARTIAL_TXN_ID_FULL)).isTrue();
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testCommitWithoutSequenceCommitsTheNewestOfMultipleCachedTransactions() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getStartLogMinerEventRow(4, PARTIAL_TXN_ID_SAME_PREFIX));
            source.processEvent(getInsertLogMinerEventRow(5, PARTIAL_TXN_ID_SAME_PREFIX, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'insert'"));

            source.processEvent(getCommitLogMinerEventRow(8, PARTIAL_TXN_ID_PARTIAL));

            // Only the transaction that started last is committed, the older one stays in the buffer
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_SAME_PREFIX)).isFalse();
            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_FULL)).isTrue();
            assertTransactionEvents(source.getTransactionCache(), 1);
            assertThat(metrics.getAmbiguousTransactionIdCount()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testRollbackWithoutSequenceDoesNotEndATransactionThatStartedAfterIt() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, PARTIAL_TXN_ID_SAME_PREFIX));
            source.processEvent(getInsertLogMinerEventRow(11, PARTIAL_TXN_ID_SAME_PREFIX, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'insert'"));

            // A range read again returns the rollback of an earlier transaction that had the same undo segment and slot
            source.processEvent(getRollbackLogMinerEventRow(5, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().containsTransaction(PARTIAL_TXN_ID_SAME_PREFIX)).isTrue();
            assertThat(source.getTransactionCache().isTransactionProcessed(PARTIAL_TXN_ID_SAME_PREFIX)).isFalse();
            assertTransactionEvents(source.getTransactionCache(), 1);
            assertThat(metrics.getAmbiguousTransactionIdCount()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testChangeWithoutSequenceIsNotBufferedInATransactionThatStartedAfterIt() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, PARTIAL_TXN_ID_FULL));
            source.processEvent(getInsertLogMinerEventRow(2, PARTIAL_TXN_ID_FULL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getStartLogMinerEventRow(10, PARTIAL_TXN_ID_SAME_PREFIX));
            source.processEvent(getInsertLogMinerEventRow(11, PARTIAL_TXN_ID_SAME_PREFIX, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'insert'"));

            // The change is older than the second transaction, so it can only belong to the first one
            source.processEvent(getUpdateLogMinerEventRow(5, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));

            final LogMinerTransactionCache cache = source.getTransactionCache();
            assertThat(cache.getTransactionEventCount(cache.getTransaction(PARTIAL_TXN_ID_FULL))).isEqualTo(2);
            assertThat(cache.getTransactionEventCount(cache.getTransaction(PARTIAL_TXN_ID_SAME_PREFIX))).isEqualTo(1);
            assertThat(cache.containsTransaction(PARTIAL_TXN_ID_PARTIAL)).isFalse();
            assertThat(metrics.getAmbiguousTransactionIdCount()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#3236")
    public void testTransactionWithoutSequenceIsNotRememberedAsProcessed() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            // No transaction in flight has the segment and slot, so the change is buffered under the id it was mined with
            source.processEvent(getInsertLogMinerEventRow(1, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'first'"));
            source.processEvent(getCommitLogMinerEventRow(2, PARTIAL_TXN_ID_PARTIAL));

            // A later transaction reuses the slot, so its rows must not be skipped as if they were already processed
            source.processEvent(getInsertLogMinerEventRow(3, PARTIAL_TXN_ID_PARTIAL, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'second'"));
            source.processEvent(getCommitLogMinerEventRow(4, PARTIAL_TXN_ID_PARTIAL));

            assertThat(source.getTransactionCache().getProcessedTransactionCount()).isZero();
            Mockito.verify(dispatcher, Mockito.times(2))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testInternalEventIsNotStoredWhenInternalEventsAreExcluded() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "false").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUpdateLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));

            // A stray INTERNAL row is dropped while INTERNAL events are excluded
            source.processEvent(getInternalLogMinerEventRow(3, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", "TEST_TABLE"));

            assertTransactionEvents(source.getTransactionCache(), 1);
        }
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testInternalEventIsStoredWhateverPrecedesIt() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            // The first event of the transaction, which an undo never reads
            source.processEvent(getInternalLogMinerEventRow(2, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", null));
            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            // After an INSERT of the same row, and of another row, which an undo never reads either
            source.processEvent(getInternalLogMinerEventRow(4, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", "TEST_TABLE"));
            source.processEvent(getInternalLogMinerEventRow(5, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAC", null));

            // Each mined INTERNAL row is stored, and which ones an undo reads is decided at commit
            assertTransactionEvents(source.getTransactionCache(), 4);
        }
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testUnnamedOperationAndInternalEventWithTheUndoFlagAreStoredButNotCountedAsUndos() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUpdateLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAA", "'update'"));

            final LogMinerEventRow unnamed = getInternalLogMinerEventRow(3, TRANSACTION_ID_1, "AAASmYAAMAAAB0HAAA", null);
            Mockito.when(unnamed.getEventType()).thenReturn(EventType.UNNAMED_OPCODE_118);
            source.processEvent(unnamed);

            final LogMinerEventRow undoFlag = getInternalLogMinerEventRow(4, TRANSACTION_ID_1, "AAASmYAAAAAAAAAAAA", null);
            Mockito.when(undoFlag.isRollbackFlag()).thenReturn(true);
            source.processEvent(undoFlag);

            assertTransactionEvents(source.getTransactionCache(), 3);
            assertThat(metrics.getNumberOfPartialRollbackCount()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testUnnamedOperationIsNotDispatchedWhenTheTransactionHasNoUndo() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            // No row of the transaction has the undo flag, so the partial rollback filter does not run for it
            final LogMinerEventRow unnamed = getInternalLogMinerEventRow(3, TRANSACTION_ID_1, "AAASmYAAMAAAB0HAAA", null);
            Mockito.when(unnamed.getEventType()).thenReturn(EventType.UNNAMED_OPCODE_118);
            source.processEvent(unnamed);
            assertTransactionEvents(source.getTransactionCache(), 2);

            source.processEvent(getCommitLogMinerEventRow(4, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2634")
    public void testAbandonedTransactionDetailsLeaveOutTheUnnamedOperation() throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        LogInterceptor.changeLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class.getName() + ".AbandonedDetails", Level.DEBUG);
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            Mockito.when(offsetContext.getScn()).thenReturn(Scn.valueOf(1L));
            Mockito.when(offsetContext.getSnapshotScn()).thenReturn(Scn.NULL);

            final Instant changeTime = Instant.now().minus(24, ChronoUnit.HOURS);
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, changeTime, "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            // The unnamed operation has no table
            final LogMinerEventRow unnamed = getInternalLogMinerEventRow(3, TRANSACTION_ID_1, "AAASmYAAMAAAB0HAAA", null);
            Mockito.when(unnamed.getEventType()).thenReturn(EventType.UNNAMED_OPCODE_118);
            Mockito.when(unnamed.getChangeTime()).thenReturn(changeTime);
            source.processEvent(unnamed);
            source.abandonTransactions(Duration.ofHours(1L));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(logInterceptor.containsWarnMessage("1 tables [")).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2666")
    public void testInternalEventIsNotStoredForATransactionNotInTheBuffer() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getInternalLogMinerEventRow(1, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", null));

            assertThat(source.getTransactionCache().getTransactionCount()).isZero();
        }
    }

    @Test
    @FixFor({ "debezium/dbz#2666", "debezium/dbz#2634" })
    public void testInternalEventAfterUpdateOfSameRowIsNotReadByAnUndoWithLobEnabled() throws Exception {
        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOB_ENABLED, "true")
                .with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true")
                .build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            // With LOB columns mined, an undo only reads an INTERNAL row after a SELECT_LOB_LOCATOR or LOB_* row
            source.processEvent(getInternalLogMinerEventRow(4, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", "TEST_TABLE"));
            source.processEvent(getRollbackToSavepointLogMinerEventRow(5, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getCommitLogMinerEventRow(6, TRANSACTION_ID_1));

            // The undo reverts the UPDATE, so only the INSERT is dispatched
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
            Mockito.verify(dispatcher, Mockito.never())
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    @Test
    @FixFor({ "DBZ-1914", "debezium/dbz#1960" })
    public void testSavepointRollbackIdempotence() throws Exception {
        final Configuration config = getConfig().build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            source.processEvent(getRollbackToSavepointLogMinerEventRow(4, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            // Simulate a new mining session
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            source.processEvent(getRollbackToSavepointLogMinerEventRow(4, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getCommitLogMinerEventRow(5, TRANSACTION_ID_1));
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    void shouldStoreDataEventUnparsedUntilCommit() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            final LogMinerTransactionCache cache = source.getTransactionCache();
            final List<LogMinerEvent> events = new ArrayList<>();
            cache.forEachEvent(cache.getTransaction(TRANSACTION_ID_1), event -> {
                events.add(event);
                return true;
            });

            assertThat(events).hasSize(1);
            assertThat(events.get(0)).isInstanceOf(LogMinerRedoEvent.class);
            assertThat(((LogMinerRedoEvent) events.get(0)).getRedoSql())
                    .isEqualTo("insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('1','Test');");
            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor({ "debezium/dbz#2943", "debezium/dbz#2935" })
    void shouldStoreInternalAndRollbackRowsAsRedoEvents() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS, "true").build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUpdateLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            source.processEvent(getInternalLogMinerEventRow(3, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB", "TEST_TABLE"));
            source.processEvent(getStartLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getUpdateLogMinerEventRow(5, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'update'"));
            // Undoes the update, which stays stored alongside the rollback row until commit time
            source.processEvent(getRollbackToSavepointLogMinerEventRow(6, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'before'"));

            final LogMinerTransactionCache cache = source.getTransactionCache();
            final List<LogMinerEvent> first = new ArrayList<>();
            cache.forEachEvent(cache.getTransaction(TRANSACTION_ID_1), event -> {
                first.add(event);
                return true;
            });
            final List<LogMinerEvent> second = new ArrayList<>();
            cache.forEachEvent(cache.getTransaction(TRANSACTION_ID_2), event -> {
                second.add(event);
                return true;
            });

            assertThat(first).hasSize(2).allMatch(LogMinerRedoEvent.class::isInstance);
            assertThat(first.get(1).getEventType()).isEqualTo(EventType.INTERNAL);
            assertThat(second).hasSize(2).allMatch(LogMinerRedoEvent.class::isInstance);
            assertThat(second.get(1).isRollbackFlag()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    void shouldParseDataEventWithTableSchemaAtCommit() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));

            // The row names a column that the relational model does not have yet
            final LogMinerEventRow insert = getInsertLogMinerEventRow(2, TRANSACTION_ID_1);
            Mockito.when(insert.getRedoSql())
                    .thenReturn("insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\",\"DATA2\") values ('1','Test','Test2');");
            source.processEvent(insert);

            // The column is added to the relational model before the transaction commits
            schema.refresh(schema.tableFor(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE")).edit()
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA2").create())
                    .create());

            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));

            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    void shouldFailToParseUnparseableDataEventAtCommit() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUnparseableInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            assertThatThrownBy(() -> source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1)))
                    .isInstanceOf(DmlParserException.class);
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    void shouldNotParseDataEventOfRolledBackTransaction() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUnparseableInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    void shouldNotParseDataEventOfAlreadyHandledTransaction() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            // Records a checkpoint past the commit of the transaction re-mined below
            source.processEvent(getRollbackLogMinerEventRow(300, TRANSACTION_ID_2, 1));

            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getUnparseableInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(250, TRANSACTION_ID_1, 1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("dbz#2049")
    void testEventFromPublicThreadIsNotSkipped() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.setCurrentRedoThreadState(buildRedoThreadState(1, "PUBLIC"));

            final LogMinerEventRow start = getStartLogMinerEventRow(1, TRANSACTION_ID_1);
            Mockito.when(start.getThread()).thenReturn(1);
            source.processEvent(start);

            final LogMinerEventRow insert = getInsertLogMinerEventRow(2, TRANSACTION_ID_1);
            Mockito.when(insert.getThread()).thenReturn(1);
            source.processEvent(insert);

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
        }
    }

    @Test
    @FixFor("dbz#2049")
    void testEventFromPrivateThreadIsSkipped() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.setCurrentRedoThreadState(buildTwoThreadRedoThreadState(1, "PUBLIC", 2, "PRIVATE"));

            final LogMinerEventRow start1 = getStartLogMinerEventRow(1, TRANSACTION_ID_1);
            Mockito.when(start1.getThread()).thenReturn(2);
            source.processEvent(start1);

            final LogMinerEventRow insert1 = getInsertLogMinerEventRow(2, TRANSACTION_ID_1);
            Mockito.when(insert1.getThread()).thenReturn(2);
            source.processEvent(insert1);

            final LogMinerEventRow start2 = getStartLogMinerEventRow(3, TRANSACTION_ID_2);
            Mockito.when(start2.getThread()).thenReturn(1);
            source.processEvent(start2);

            final LogMinerEventRow insert2 = getInsertLogMinerEventRow(4, TRANSACTION_ID_2);
            Mockito.when(insert2.getThread()).thenReturn(1);
            source.processEvent(insert2);

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNotNull();
        }
    }

    @Test
    @FixFor("dbz#2049")
    void testRedoThreadTransitionFromPublicToPrivateLogsWarning() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getConfig().build())) {
            source.setCurrentRedoThreadState(buildRedoThreadState(1, "PUBLIC"));
            source.detectRedoThreadTransitions(buildRedoThreadState(1, "PRIVATE"));

            assertThat(logInterceptor.containsWarnMessage(
                    "Redo Thread 1 just changed from PUBLIC to PRIVATE, which can lead to data loss and unexpected results."))
                    .isTrue();
        }
    }

    @Test
    @FixFor("dbz#2049")
    void testRedoThreadTransitionFromPrivateToPublicLogsWarning() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getConfig().build())) {
            source.setCurrentRedoThreadState(buildRedoThreadState(1, "PRIVATE"));
            source.detectRedoThreadTransitions(buildRedoThreadState(1, "PUBLIC"));

            assertThat(logInterceptor.containsWarnMessage(
                    "Redo Thread 1 just changed from PRIVATE to PUBLIC, which can lead to unexpected results."))
                    .isTrue();
        }
    }

    @Test
    @FixFor({ "dbz#2777", "debezium/dbz#2935" })
    void testTransactionEventsCountTracksCachedEvents() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            final LogMinerTransactionCache cache = source.getTransactionCache();
            assertTransactionEvents(cache, 0);

            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            source.processEvent(getUpdateLogMinerEventRow(3, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'update'"));
            source.processEvent(getStartLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(5, TRANSACTION_ID_2));
            assertTransactionEvents(cache, 3);

            // The undo is resolved at commit time, so the undone update stays buffered alongside the rollback event
            source.processEvent(getRollbackToSavepointLogMinerEventRow(6, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'insert'"));
            assertTransactionEvents(cache, 4);

            source.processEvent(getCommitLogMinerEventRow(7, TRANSACTION_ID_1));
            assertTransactionEvents(cache, 1);

            source.processEvent(getRollbackLogMinerEventRow(8, TRANSACTION_ID_2));
            assertTransactionEvents(cache, 0);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfRecycleBinTableWhoseOriginalTableIsNotCaptured() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            // the recycle bin is asked once, and the warning is logged once for the table
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Skipping changes of table")).hasSize(1);
            assertThat(logInterceptor.containsWarnMessage("DBZ_TMP_1")).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfRecycleBinTableWhoseOriginalSchemaIsNotIncluded() throws Exception {
        final Configuration config = getConfig().with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\..*").build();
        try (var source = getChangeEventSource(config)) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "OTHER", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfRecycleBinTableWhoseOriginalTableIsCaptured() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_KEEP"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            // a captured table is not touched, the regular processing decides
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfRecycleBinTableThatIsNotInTheRecycleBin() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfRecycleBinTableWhenTheRecycleBinCannotBeQueried() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBinFailure = new SQLException("ORA-00942: table or view does not exist");

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldAskTheRecycleBinOnceForNameThatIsNotInItUntilTheRetryTime() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            for (int i = 0; i < 3; i++) {
                source.processEvent(getDroppedTableInsertLogMinerEventRow(2 + i, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));
            }
            assertThat(source.recycleBinQueries).isEqualTo(1);

            source.now += 61_000L;
            source.processEvent(getDroppedTableInsertLogMinerEventRow(5, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));
            assertThat(source.recycleBinQueries).isEqualTo(2);

            // nothing is skipped meanwhile
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(4);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldAskTheFailingRecycleBinOnceAndWarnOnceUntilTheRetryTime() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBinFailure = new SQLException("ORA-00942: table or view does not exist");

            for (int i = 0; i < 3; i++) {
                source.processEvent(getDroppedTableInsertLogMinerEventRow(2 + i, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));
            }
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Cannot find the original table")).hasSize(1);

            source.now += 61_000L;
            source.processEvent(getDroppedTableInsertLogMinerEventRow(5, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));
            assertThat(source.recycleBinQueries).isEqualTo(2);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Cannot find the original table")).hasSize(2);

            // the decision does not change, nothing is skipped
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(4);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldAskTheRecycleBinOncePerNameWhenThereAreManyNames() throws Exception {
        final int names = 5_000;
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            final AtomicReference<TableId> tableId = new AtomicReference<>();
            final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L);
            Mockito.when(row.getTableId()).thenAnswer(invocation -> tableId.get());
            for (int round = 0; round < 2; round++) {
                for (int i = 0; i < names; i++) {
                    tableId.set(addRecycleBinTable(source, i));
                    source.processEvent(row);
                }
            }

            assertThat(source.recycleBinQueries).isEqualTo(names);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Skipping changes of table")).hasSize(names);
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotEvictRecycleBinNameThatIsStillUsed() throws Exception {
        // one more than the number of names that are kept, not counting the used one
        final int names = 10_001;
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            final AtomicReference<TableId> tableId = new AtomicReference<>();
            final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L);
            Mockito.when(row.getTableId()).thenAnswer(invocation -> tableId.get());
            for (int i = 1; i <= names; i++) {
                tableId.set(addRecycleBinTable(source, i));
                source.processEvent(row);
                if (i % 1_000 == 0) {
                    tableId.set(addRecycleBinTable(source, 0));
                    source.processEvent(row);
                }
            }
            tableId.set(addRecycleBinTable(source, 0));
            source.processEvent(row);

            assertThat(source.recycleBinQueries).isEqualTo(names + 1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotFailWhenTheObjectIdOfCapturedTableHasNoValue() throws Exception {
        refreshTableWithObjectId("DBZ_KEEP", 250290L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KEEP");
        schema.getTables().overwriteTable(schema.tableFor(tableId).edit().removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID)
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).create()).create());
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // the table is not known by the object id, so the original name decides
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    private TableId addRecycleBinTable(BufferedStreamingChangeEventSource source, int number) {
        final String name = String.format("BIN$%022d==$0", number);
        source.recycleBin.put(name, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_" + number));
        return new TableId(CATALOG_NAME, "DEBEZIUM", name);
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfCapturedTableThatWasRenamedToExcludedNameAndDropped() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // the rename was not read yet, so the change is from the time when the table was captured
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            assertThat(source.recycleBinQueries).isEqualTo(0);
            assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfRenamedTableOnceTheRenameWasRead() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        schema.getTables().removeTable(new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_BEFORE_RENAME"));
        assertThat(schema.getTableIdByObjectId(250290L, null)).isNotNull();
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // the object id is still cached for the old name, but the table is no longer captured
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfRenamedTableWhenTheOldNameIsAnotherTable() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250291L);
        assertThat(schema.getTableIdByObjectId(250290L, null)).isNotNull();
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // the table with the old name was created again and is another object
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfExcludedTableThatIsInTheSchema() throws Exception {
        refreshTableWithObjectId("DBZ_TMP_1", 250290L);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // the schema can also have tables that are not captured
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangeOfRenamedTableWithoutRecordedObjectId() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", null);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L));

            // without an object id the last name of the table decides
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldResolveChangeOfRenamedTableUnderOldNameWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        try (var source = getChangeEventSource(getExcludeListConfig()
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250290L);
            source.processEvent(event);

            assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_BEFORE_RENAME"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            assertThat(source.recycleBinQueries).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangesOfPartitionedTableThatWasRenamedToExcludedNameAndDropped() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));
            source.recycleBinObjectId = 250290L;

            // the rows have the object ids of two partitions
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250291L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250292L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250291L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(3);
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangesOfPartitionedTableOnceTheRenameWasRead() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));
            source.recycleBinObjectId = 250290L;

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250291L));
            schema.getTables().removeTable(new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_BEFORE_RENAME"));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250291L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250292L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Skipping changes of table")).hasSize(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldSkipChangesOfPartitionedTableThatWasNeverCaptured() throws Exception {
        refreshTableWithObjectId("DBZ_BEFORE_RENAME", 250290L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));
            source.recycleBinObjectId = 250280L;

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250281L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250282L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Skipping changes of table")).hasSize(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldResolveChangesOfPartitionedTableInRecycleBinWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        for (String originalName : List.of("DBZ_KNOWN", "DBZ_TMP_1")) {
            final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
            try (var source = getChangeEventSource(getExcludeListConfig()
                    .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
                source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", originalName));
                source.recycleBinObjectId = 250285L;

                for (long partitionId : new long[]{ 250286L, 250287L, 250286L }) {
                    final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2 + partitionId, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME,
                            partitionId);
                    source.processEvent(event);
                    assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN"));
                }

                assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(3);
                assertThat(source.recycleBinQueries).isEqualTo(1);
                assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isFalse();
                assertThat(logInterceptor.containsWarnMessage("Failed to resolve a table")).isFalse();
            }
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldWarnWhenSkippedTableWasRenamedToCapturedNameWhenRecoveryIsEnabled() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig()
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_KNOWN"));

            // the rename was not read
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250285")).hasSize(1);
            assertThat(logInterceptor.containsWarnMessage("with the name 'ORCLPDB1.DEBEZIUM.DBZ_KNOWN', which matches the filters")).isTrue();

            // the rename was read
            registerTableWithObjectId("DBZ_KNOWN", 250285L);
            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L);
            source.processEvent(event);
            assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotResolveChangesOfIndexOrganizedTableInRecycleBinWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getExcludeListConfig()
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));
            source.recycleBinObjectId = 250285L;
            source.recycleBinPartitionedHeap = false;

            // the rows have the object id of the index
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250286L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250286L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.recycleBinQueries).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("it is index-organized")).hasSize(1);
            assertThat(logInterceptor.containsWarnMessage("Skipping changes of table")).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfPurgedTable() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            // the name of a purged table says nothing about the table, so nothing is skipped
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250282", 250282L));

            assertThat(source.recycleBinQueries).isZero();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    // ---- log.mining.dropped.table.recovery ---------------------------------------------------------------------------

    private Configuration.Builder getRecoveryConfig(String includeList) {
        return getConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, includeList)
                .with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true);
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldResolveChangeOfPurgedCapturedTableByObjectIdWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
            source.processEvent(event);

            assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // another RESETLOGS SCN, the same SCN at another time, and a history without the incarnation
            "1920978:2026-01-01 10:00:00/0:2026-01-01 10:00:00", "1920977:2026-01-02 10:00:00/0:2026-01-01 10:00:00",
            "1920977:2026-01-01 10:00:00/1:2026-01-03 10:00:00", "1920977:2026-01-01 10:00:00", "none"
    })
    @FixFor("debezium/dbz#3365")
    void shouldSkipWithWarningChangeOfDroppedTableRecordedInAnotherIncarnation(String recorded) throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN");
        final TableEditor editor = schema.tableFor(tableId).edit().removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION);
        if (!"none".equals(recorded)) {
            editor.addAttribute(incarnationAttribute(recorded));
        }
        schema.refresh(editor.create());
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("was not recorded in the current database incarnation")).hasSize(1);
        }
    }

    @ParameterizedTest
    @CsvSource({ "DBZ_A,DBZ_B", "DBZ_B,DBZ_A" })
    @FixFor("debezium/dbz#3365")
    void shouldEmitRowToTableOfCurrentIncarnationWhenLostTableHasTheSameObjectId(String lost, String current) throws Exception {
        // the history is recovered before the incarnation of the database is read
        schema.setDatabaseIncarnation(null, null);
        registerTableWithObjectId(current, 250285L);
        registerTableWithObjectId(lost, 250285L);
        final TableId lostId = TableId.parse("ORCLPDB1.DEBEZIUM." + lost);
        schema.refresh(schema.tableFor(lostId).edit()
                .removeAttribute(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION)
                .addAttribute(incarnationAttribute("1:2000-01-01 00:00:00"))
                .create());
        schema.setDatabaseIncarnation(INCARNATION, null);

        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_.").build())) {
            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
            source.processEvent(event);

            assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM." + current));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotRecoverChangeOlderThanTheIncarnationOfThePluggableDatabase() throws Exception {
        final OracleConnection.PdbIncarnation flashedBack = new OracleConnection.PdbIncarnation("1:2026-01-03 10:00:00", Scn.valueOf(100));
        schema.setDatabaseIncarnation(flashedBack.appendTo(DATABASE_INCARNATION), flashedBack.startScn());
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN");
        schema.refresh(schema.tableFor(tableId).edit()
                .addAttribute(incarnationAttribute(flashedBack.appendTo(DATABASE_INCARNATION)))
                .create());
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            Mockito.when(source.lookup.getPdbIncarnation()).thenReturn(flashedBack);

            source.processEvent(getDroppedTableInsertLogMinerEventRow(99, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("is older than the current incarnation")).hasSize(1);

            source.processEvent(getDroppedTableInsertLogMinerEventRow(100, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldReadThePluggableDatabaseIncarnationAtMostOnceForEachMiningSession() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, Instant.now()));
            Mockito.verify(source.lookup, Mockito.never()).getPdbIncarnation();

            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            source.processEvent(getDdlLogMinerEventRow(5, TRANSACTION_ID_1));
            Mockito.verify(source.lookup, Mockito.times(1)).getPdbIncarnation();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(3);

            // flashed back while the connector runs, seen from the next mining session
            Mockito.when(source.lookup.getPdbIncarnation())
                    .thenReturn(new OracleConnection.PdbIncarnation("1:2026-01-03 10:00:00", Scn.valueOf(6)));
            source.startMiningSession(Scn.ONE, Scn.valueOf(10), 1);
            source.processEvent(getDroppedTableInsertLogMinerEventRow(7, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            Mockito.verify(source.lookup, Mockito.times(2)).getPdbIncarnation();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(3);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldReadThePluggableDatabaseIncarnationBeforeATableStatement() throws Exception {
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.TEST_TABLE").build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1, 1));

            Mockito.verify(source.lookup, Mockito.times(1)).getPdbIncarnation();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldRecoverNothingWhenThePluggableDatabaseIncarnationIsNotKnown() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            Mockito.when(source.lookup.getPdbIncarnation()).thenReturn(null);
            source.prepareJdbcConnection(false);
            source.prepareJdbcConnection(true);
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(schema.getDatabaseIncarnation()).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Cannot read the incarnation of the pluggable database")).hasSize(1);
            assertThat(logInterceptor.containsWarnMessage("needs SELECT ON V_$PDB_INCARNATION")).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldReadThePluggableDatabaseIncarnationAgainWithANewSession() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            Mockito.when(source.lookup.getPdbIncarnation())
                    .thenThrow(new SQLException("ORA-03113: end-of-file on communication channel"))
                    .thenReturn(PDB_INCARNATION);
            source.prepareJdbcConnection(false);
            assertThat(schema.getDatabaseIncarnation()).isEqualTo(INCARNATION);

            // the pluggable database is closed, the connector goes on without the recovery
            Mockito.when(source.lookup.getPdbIncarnation()).thenThrow(new DebeziumException("Failed to set session container"));
            source.prepareJdbcConnection(true);
            assertThat(schema.getDatabaseIncarnation()).isNull();
            assertThat(logInterceptor.getLoggingEvents("Cannot read the incarnation of the pluggable database"))
                    .singleElement()
                    .satisfies(entry -> {
                        assertThat(entry.getFormattedMessage()).doesNotContain("V_$PDB_INCARNATION");
                        assertThat(entry.getThrowableProxy().getMessage()).isEqualTo("Failed to set session container");
                    });
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotReadThePluggableDatabaseIncarnationWithoutOne() throws Exception {
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN")
                .with(OracleConnectorConfig.PDB_NAME, "")
                .build())) {
            source.prepareJdbcConnection(false);

            Mockito.verify(source.lookup, Mockito.never()).getPdbIncarnation();
            assertThat(schema.getDatabaseIncarnation()).isEqualTo(DATABASE_INCARNATION);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldReadIncarnationAgainWhenReconnected() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final OracleConnection connection = connectionFactory.mainConnection();
        Mockito.when(connection.getDatabaseIncarnation()).thenReturn(DATABASE_INCARNATION, "1920978:2026-01-02 10:00:00");
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.prepareJdbcConnection(false);
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);

            source.prepareJdbcConnection(true);
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotReadIncarnationWhenRecoveryIsNotEnabled() throws Exception {
        final OracleConnection connection = connectionFactory.mainConnection();
        try (var source = getChangeEventSource(getConfig().build())) {
            source.prepareJdbcConnection(false);
            source.prepareJdbcConnection(true);

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            Mockito.verify(connection, Mockito.never()).getDatabaseIncarnation();
            Mockito.verify(source.lookup, Mockito.never()).getPdbIncarnation();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldResolveChangeOfCapturedTableInRecycleBinByObjectIdWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L);
            source.processEvent(event);

            assertThat(event.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            // the object id names the table, the recycle bin is not asked
            assertThat(source.recycleBinQueries).isEqualTo(0);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldResolveChangeOfPurgedCapturedTableWhenOnlyExcludeListIsConfigured() throws Exception {
        registerTableWithObjectId("DBZ_KEEP", 250285L);
        try (var source = getChangeEventSource(getExcludeListConfig().with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            // UNKNOWN.OBJ# passes the exclude list, so without the recovery it reaches the dictionary mismatch fail-fast
            final LogMinerEventRow purged = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
            final LogMinerEventRow recycleBin = getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250285L);
            source.processEvent(purged);
            source.processEvent(recycleBin);

            assertThat(purged.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KEEP"));
            assertThat(recycleBin.getTableId()).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KEEP"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(2);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldSkipChangeOfKnownDroppedTableThatIsNotCapturedWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_TMP_1", 250284L);
        try (var source = getChangeEventSource(getExcludeListConfig().with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250284", 250284L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldSkipWithOneWarningPerObjectPurgedTableThatIsNotKnownWhenRecoveryIsEnabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        // the default failure handling mode is fail, which does not apply to an object the connector does not know
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250282", 250282L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250282", 250282L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250282")).hasSize(1);
            assertThat(logInterceptor.containsWarnMessage("the change is skipped")).isTrue();

            source.processEvent(getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250283", 250283L));
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250283")).hasSize(1);

            // a change of a captured table that follows is processed
            source.processEvent(getDroppedTableInsertLogMinerEventRow(5, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldEmitChangesOfDroppedTableOnceItsRenameToCapturedNameWasRead() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            // the table is not captured yet, so its object id is not known
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250285")).hasSize(1);

            // the rename was read
            registerTableWithObjectId("DBZ_KNOWN", 250285L);
            for (int scn = 3; scn <= 4; scn++) {
                final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(scn, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
                Mockito.when(row.getRedoSql()).thenReturn("insert into \"UNKNOWN\".\"OBJ# 250285\"(\"COL 1\") values (HEXTORAW('6162'));");
                source.processEvent(row);
            }
            source.processEvent(getCommitLogMinerEventRow(5, TRANSACTION_ID_1));

            // the redo is parsed at the commit, where the changes must not be lost because of the first warning
            Mockito.verify(dispatcher, Mockito.times(2))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.CREATE));
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldWarnThatChangesAreNotRecoveredAfterTheRenameToCapturedNameWasRead() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            // the rename was read, but nothing is known about the columns
            refreshTableWithObjectId("DBZ_KNOWN", 250285L);
            for (int scn = 3; scn <= 4; scn++) {
                source.processEvent(getDroppedTableInsertLogMinerEventRow(scn, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            }

            // the warning about the unknown object id must not hide the one about the captured table
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("its columns are not known to be numbered")).hasSize(1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "UNKNOWN", "none" })
    @FixFor("debezium/dbz#3365")
    void shouldSkipChangeOfDroppedTableWhoseColumnOrderIsNotKnown(String columnOrder) throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN");
        final TableEditor editor = schema.tableFor(tableId).edit().removeAttribute(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER);
        if (!"none".equals(columnOrder)) {
            editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER).value(columnOrder).create());
        }
        schema.refresh(editor.create());
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("its columns are not known to be numbered")).hasSize(1);
        }
    }

    @ParameterizedTest
    @CsvSource({
            // as read from DDL, and as reported by the JDBC driver in the snapshot
            "ROWID, 12", "ROWID, -8", "UROWID, 1111", "UROWID, -8", "LONG, -1",
            "TIMESTAMP(6) WITH TIME ZONE, -101", "TIMESTAMP(6) WITH LOCAL TIME ZONE, -102"
    })
    @FixFor("debezium/dbz#3365")
    void shouldSkipChangeOfDroppedTableWithColumnOfUnsupportedType(String typeName, int jdbcType) throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 77538L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN");
        // a table of the snapshot is recorded with MATCHES
        schema.refresh(schema.tableFor(tableId).edit()
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("X").type(typeName).jdbcType(jdbcType).create())
                .create());
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            for (long scn = 2; scn <= 3; scn++) {
                final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(scn, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 77538", 77538L);
                // as reported by Oracle 19.3 and 23.26 for the ROWID AAAAB0AABAAAAOhAAA
                Mockito.when(row.getRedoSql()).thenReturn("insert into \"UNKNOWN\".\"OBJ# 77538\"(\"COL 1\",\"COL 2\") values "
                        + "(HEXTORAW('c102'),HEXTORAW('00000074004003a10000'));");
                source.processEvent(row);
            }

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("it has a column of a data type whose values cannot be read")).hasSize(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldSkipChangeOfDroppedTableWithColumnNumberTheModelDoesNotHave() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        // the default failure handling mode is fail
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            for (long scn = 2; scn <= 3; scn++) {
                final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(scn, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
                Mockito.when(row.getRedoSql()).thenReturn("insert into \"UNKNOWN\".\"OBJ# 250285\"(\"COL 1\",\"COL 2\") values ('1','2');");
                source.processEvent(row);
            }
            source.processEvent(getCommitLogMinerEventRow(4, TRANSACTION_ID_1));

            assertThat(logInterceptor.getLogEntriesThatContainsMessage("does not match the connector's model")).hasSize(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldWarnThatTableIsNotKnownForCachedObjectIdOfRemovedTable() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            removeTable("DBZ_KNOWN");

            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250285")).hasSize(1);
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("its columns are not known to be numbered")).isEmpty();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldDecideUnknownRecycleBinTableByItsOriginalNameWhenRecoveryIsEnabled() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotResolveChangeOfDroppedTableToTableCreatedAgainWithTheSameName() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            removeTable("DBZ_KNOWN");
            registerTableWithObjectId("DBZ_KNOWN", 250299L);

            // the object id of the dropped table is still cached with the name
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id 250285")).hasSize(1);

            source.processEvent(getDroppedTableInsertLogMinerEventRow(4, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250299", 250299L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldSearchTheTablesAndWarnOncePerUnknownObjectWhenThereAreManyObjects() throws Exception {
        // more than the default of object.id.cache.size
        final int objects = 1_000;
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        schema = Mockito.spy(schema);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            Mockito.clearInvocations(schema);
            final AtomicLong id = new AtomicLong();
            final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 1", 1L);
            Mockito.when(row.getObjectId()).thenAnswer(invocation -> id.get());
            for (int round = 0; round < 2; round++) {
                for (long objectId = 1; objectId <= objects; objectId++) {
                    row.setTableId(new TableId(CATALOG_NAME, "UNKNOWN", "OBJ# " + objectId));
                    id.set(objectId);
                    source.processEvent(row);
                }
            }

            Mockito.verify(schema, Mockito.times(objects)).tableIds();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("Failed to resolve a table for object id")).hasSize(objects);
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();

            // the unknown objects do not evict the captured table
            source.processEvent(getDroppedTableInsertLogMinerEventRow(3, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            Mockito.verify(schema, Mockito.times(objects)).tableIds();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldCheckTheColumnTypesOfDroppedTableOnceUntilTheTableChanges() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_KNOWN");
        final Table table = Mockito.spy(schema.tableFor(tableId));
        schema = Mockito.spy(schema);
        Mockito.doReturn(table).when(schema).tableFor(tableId);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            for (int scn = 2; scn <= 10; scn++) {
                source.processEvent(getDroppedTableInsertLogMinerEventRow(scn, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            }
            Mockito.verify(table, Mockito.times(1)).columns();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(9);

            // the check is repeated for the changed table
            Mockito.doCallRealMethod().when(schema).tableFor(tableId);
            schema.refresh(schema.tableFor(tableId).edit()
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("X").type("LONG").jdbcType(Types.LONGVARCHAR).create())
                    .create());
            source.processEvent(getDroppedTableInsertLogMinerEventRow(11, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(9);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldKeepSkippingUnreadableDroppedTableAfterChangesOfManyOtherObjects() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").build())) {
            processDroppedTableTransaction(source, 1, "insert into \"UNKNOWN\".\"OBJ# 250285\"(\"COL 1\",\"COL 2\") values ('1','2');");

            final AtomicLong id = new AtomicLong();
            final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(5, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 1", 1L);
            Mockito.when(row.getObjectId()).thenAnswer(invocation -> id.get());
            for (long objectId = 1; objectId <= 1_000; objectId++) {
                row.setTableId(new TableId(CATALOG_NAME, "UNKNOWN", "OBJ# " + objectId));
                id.set(objectId);
                source.processEvent(row);
            }

            // this row could be read, but an earlier one of the table is missing
            processDroppedTableTransaction(source, 10, "insert into \"UNKNOWN\".\"OBJ# 250285\"(\"COL 1\") values ('1');");

            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("does not match the connector's model")).hasSize(1);
        }
    }

    private void processDroppedTableTransaction(BufferedStreamingChangeEventSource source, long scn, String redoSql) throws Exception {
        final String transactionId = scn == 1 ? TRANSACTION_ID_1 : TRANSACTION_ID_2;
        final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(scn + 1, transactionId, "UNKNOWN", "OBJ# 250285", 250285L);
        Mockito.when(row.getRedoSql()).thenReturn(redoSql);
        source.processEvent(getStartLogMinerEventRow(scn, transactionId));
        source.processEvent(row);
        source.processEvent(getCommitLogMinerEventRow(scn + 2, transactionId));
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldForgetThatObjectIdWasUnknownWhenTheTableIsRegistered() {
        // The lookup of an object id the connector does not know is cached, which must not outlive the registration
        assertThat(schema.getTableIdByObjectId(250295L, null)).isNull();
        assertThat(schema.getTableIdByObjectId(250295L, null)).isNull();

        registerTableWithObjectId("DBZ_LATE", 250295L);

        assertThat(schema.getTableIdByObjectId(250295L, null)).isEqualTo(TableId.parse("ORCLPDB1.DEBEZIUM.DBZ_LATE"));
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldSkipWithOneWarningEveryChangeOfDroppedCapturedTableWithLobColumn() throws Exception {
        registerLobTableWithObjectId("DBZ_KNOWN", 250285L);
        final Configuration config = getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").with(OracleConnectorConfig.LOB_ENABLED, true).build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            long scn = 2;
            for (EventType eventType : List.of(EventType.INSERT, EventType.UPDATE, EventType.DELETE, EventType.SELECT_LOB_LOCATOR,
                    EventType.LOB_WRITE, EventType.LOB_ERASE, EventType.XML_BEGIN, EventType.XML_WRITE, EventType.XML_END,
                    EventType.EXTENDED_STRING_BEGIN, EventType.EXTENDED_STRING_WRITE)) {
                final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(scn++, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
                Mockito.when(event.getEventType()).thenReturn(eventType);
                source.processEvent(event);
            }

            final Transaction transaction = source.getTransactionCache().getTransaction(TRANSACTION_ID_1);
            assertThat(transaction == null ? 0 : transaction.getNumberOfEvents()).isZero();
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("so its changes are not recovered")).hasSize(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotStopForLobOfExistingTableWhenRecoveryIsEnabled() throws Exception {
        registerLobTableWithObjectId("DBZ_KNOWN", 250285L);
        final Configuration config = getRecoveryConfig("DEBEZIUM\\.DBZ_KNOWN").with(OracleConnectorConfig.LOB_ENABLED, true).build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getExistingTableLobLocatorLogMinerEventRow(2, TRANSACTION_ID_1, "DBZ_KNOWN", 250285L));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(logInterceptor.containsMessage("so its changes are not recovered")).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#3365")
    void shouldNotChangeBehaviorForPurgedTablesWhenRecoveryIsDisabled() throws Exception {
        registerTableWithObjectId("DBZ_KNOWN", 250285L);
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            final LogMinerEventRow event = getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "UNKNOWN", "OBJ# 250285", 250285L);
            source.processEvent(event);

            // not resolved, left to the dictionary mismatch fail-fast when the transaction commits
            assertThat(event.getTableId()).isEqualTo(new TableId(CATALOG_NAME, "UNKNOWN", "OBJ# 250285"));
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldNotSkipChangeOfTableWithRegularName() throws Exception {
        try (var source = getChangeEventSource(getExcludeListConfig().build())) {
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.recycleBinQueries).isZero();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#3364")
    void shouldLeaveDroppedTablesToTheHybridStrategy() throws Exception {
        final Configuration config = getExcludeListConfig().with(OracleConnectorConfig.LOG_MINING_STRATEGY, "hybrid").build();
        try (var source = getChangeEventSource(config)) {
            source.recycleBin.put(RECYCLE_BIN_NAME, new TableId(CATALOG_NAME, "DEBEZIUM", "DBZ_TMP_1"));

            source.processEvent(getDroppedTableInsertLogMinerEventRow(2, TRANSACTION_ID_1, "DEBEZIUM", RECYCLE_BIN_NAME, 250283L));

            // the hybrid strategy resolves the table by itself at commit
            assertThat(source.recycleBinQueries).isZero();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldSkipEventForNonCapturedTableResolvedFromPrimaryOnPhysicalStandby() throws Exception {
        final Configuration config = getPhysicalStandbyConfig().build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        final OracleConnection primary = connectionFactory.mainConnection();
        Mockito.when(primary.getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L))
                .thenReturn(new TableId(CATALOG_NAME, "SYS", "MY_TABLE"));

        try (var source = getChangeEventSource(config)) {
            source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L));

            Mockito.verify(primary).setSessionToPdb(connectorConfig.getPdbName());
            Mockito.verify(primary).getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L);
            Mockito.verify(primary).resetSessionToCdb();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldFailWhenPrimaryCannotResolveObjectOnPhysicalStandby() throws Exception {
        // The mocked primary resolves nothing unless stubbed, which mirrors an object unknown to its catalog.
        try (var source = getChangeEventSource(getPhysicalStandbyConfig().build())) {
            assertThatThrownBy(() -> source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L)))
                    .isInstanceOf(DebeziumException.class)
                    .hasMessageContaining("Failed to resolve a table for object id 250282");
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldSkipEventWhenPrimaryCannotResolveObjectOnPhysicalStandbyAndFailureModeIsWarn() throws Exception {
        final Configuration config = getPhysicalStandbyConfig()
                .with(CommonConnectorConfig.EVENT_PROCESSING_FAILURE_HANDLING_MODE, "warn")
                .build();
        final LogInterceptor logInterceptor = new LogInterceptor(AbstractLogMinerStreamingChangeEventSource.class);

        try (var source = getChangeEventSource(config)) {
            source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L));

            assertThat(logInterceptor.containsWarnMessage("Failed to resolve a table for object id 250282")).isTrue();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldNotQueryPrimaryForUnresolvableObjectWhenNotPhysicalStandby() throws Exception {
        final Configuration config = getConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.TEST_TABLE")
                .with(OracleConnectorConfig.LOG_MINING_STRATEGY, "hybrid")
                .build();
        final OracleConnection primary = connectionFactory.mainConnection();

        try (var source = getChangeEventSource(config)) {
            assertThatThrownBy(() -> source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L)))
                    .isInstanceOf(DebeziumException.class);

            Mockito.verify(primary, Mockito.never()).getTableIdByObjectId(any(), Mockito.anyLong(), Mockito.anyLong());
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldProcessEventForCapturedTableResolvedFromPrimaryOnPhysicalStandby() throws Exception {
        final Configuration config = getPhysicalStandbyConfig().build();
        final TableId resolvedTableId = new TableId(CATALOG_NAME, "DEBEZIUM", "TEST_TABLE");
        final OracleConnection primary = connectionFactory.mainConnection();
        // The stub only matches when the streaming source hands the event's catalog to the lookup.
        Mockito.when(primary.getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L)).thenReturn(resolvedTableId);

        try (var source = getChangeEventSource(config)) {
            final LogMinerEventRow event = getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L);
            source.processEvent(event);

            // The identifier must match the relational model's table, including its catalog; otherwise the
            // event is treated as one for a newly discovered table and a schema change is dispatched for it.
            assertThat(event.getTableId()).isEqualTo(resolvedTableId);
            Mockito.verify(dispatcher, Mockito.never()).dispatchSchemaChangeEvent(any(), any(), any(), any());
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1).getNumberOfEvents()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldQueryPrimaryOnceForRepeatedEventsOfNonCapturedObjectOnPhysicalStandby() throws Exception {
        final Configuration config = getPhysicalStandbyConfig().build();
        final OracleConnection primary = connectionFactory.mainConnection();
        Mockito.when(primary.getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L))
                .thenReturn(new TableId(CATALOG_NAME, "SYS", "MY_TABLE"));

        try (var source = getChangeEventSource(config)) {
            source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L));
            source.processEvent(getUnresolvableInsertLogMinerEventRow(3, TRANSACTION_ID_1, 250282L));

            Mockito.verify(primary, Mockito.times(1)).getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L);
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldQueryPrimaryAgainWhenDataObjectIdChangesOnPhysicalStandby() throws Exception {
        final Configuration config = getPhysicalStandbyConfig().build();
        final OracleConnection primary = connectionFactory.mainConnection();
        Mockito.when(primary.getTableIdByObjectId(eq(CATALOG_NAME), eq(250282L), Mockito.anyLong()))
                .thenReturn(new TableId(CATALOG_NAME, "SYS", "MY_TABLE"));

        try (var source = getChangeEventSource(config)) {
            // A truncate or a table move assigns a new data object id, which must invalidate the cached answer.
            source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L, 250282L));
            source.processEvent(getUnresolvableInsertLogMinerEventRow(3, TRANSACTION_ID_1, 250282L, 250283L));

            Mockito.verify(primary).getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L);
            Mockito.verify(primary).getTableIdByObjectId(CATALOG_NAME, 250282L, 250283L);
        }
    }

    @Test
    @FixFor("debezium/dbz#2798")
    void shouldCacheUnresolvableObjectFromPrimaryOnPhysicalStandbyWhenFailureModeIsWarn() throws Exception {
        final Configuration config = getPhysicalStandbyConfig()
                .with(CommonConnectorConfig.EVENT_PROCESSING_FAILURE_HANDLING_MODE, "warn")
                .build();
        final OracleConnection primary = connectionFactory.mainConnection();

        try (var source = getChangeEventSource(config)) {
            source.processEvent(getUnresolvableInsertLogMinerEventRow(2, TRANSACTION_ID_1, 250282L));
            source.processEvent(getUnresolvableInsertLogMinerEventRow(3, TRANSACTION_ID_1, 250282L));

            Mockito.verify(primary, Mockito.times(1)).getTableIdByObjectId(CATALOG_NAME, 250282L, 250282L);
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedWhenItsTransactionCommits() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchSchemaChangeEvent(any(), any(), any(), any());

            source.processEvent(getCommitLogMinerEventRow(102, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchSchemaChangeEvent(any(), any(), any(), any());
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsNotAppliedWhenItsTransactionRollsBack() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(102, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchSchemaChangeEvent(any(), any(), any(), any());
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedOnceWhenRereadAfterAnotherTransactionCommits() throws Exception {
        assertSchemaChangeIsAppliedOnceWhenRereadAfterAnotherTransactionEnds(false);
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedOnceWhenRereadAfterAnotherTransactionRollsBack() throws Exception {
        assertSchemaChangeIsAppliedOnceWhenRereadAfterAnotherTransactionEnds(true);
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedAfterRestartWhenAnotherTransactionCommittedBeforeItsCommit() throws Exception {
        assertSchemaChangeIsAppliedAfterRestartWhenAnotherTransactionEndedBeforeItsCommit(false);
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedAfterRestartWhenAnotherTransactionRolledBackBeforeItsCommit() throws Exception {
        assertSchemaChangeIsAppliedAfterRestartWhenAnotherTransactionEndedBeforeItsCommit(true);
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeOfExcludedUserIsNotApplied() throws Exception {
        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST, TestHelper.SCHEMA_USER)
                .build();
        try (var source = getChangeEventSource(config)) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(102, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchSchemaChangeEvent(any(), any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeIsAppliedWhenTransactionDataIsSkippedByUserName() throws Exception {
        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, TestHelper.SCHEMA_USER)
                .build();
        try (var source = getChangeEventSource(config)) {
            final LogMinerEventRow start = getStartLogMinerEventRow(100, TRANSACTION_ID_1);
            Mockito.when(start.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
            source.processEvent(start);
            source.processEvent(getInsertLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(102, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(103, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchSchemaChangeEvent(any(), any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testSchemaChangeAlreadySentIsSkippedWhenTransactionIsResumed() throws Exception {
        // The offsets show that the schema change, the transaction's first event, was sent before a restart
        Mockito.when(offsetContext.getTransactionId()).thenReturn(TRANSACTION_ID_1);
        Mockito.when(offsetContext.getTransactionSequence()).thenReturn(1L);
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(102, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(103, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchSchemaChangeEvent(any(), any(), any(), any());
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @Test
    @FixFor("debezium/dbz#2943")
    public void testRowAfterSchemaChangeInSameTransactionIsParsedWithChangedSchema() throws Exception {
        // Applying the schema change adds the column to the relational model
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE");
        Mockito.doAnswer(invocation -> {
            schema.refresh(schema.tableFor(tableId).edit()
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA2").create())
                    .create());
            return null;
        }).when(dispatcher).dispatchSchemaChangeEvent(any(), any(), any(), any());

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));

            // A column added with a sequence default is filled in for the existing rows by updates that follow the
            // schema change in its transaction
            final LogMinerEventRow update = getUpdateLogMinerEventRow(102, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Test'");
            Mockito.when(update.getRedoSql())
                    .thenReturn("update \"DEBEZIUM\".\"TEST_TABLE\" set \"DATA2\" = '3' where \"ID\" = '1' and ROWID = 'AAAAAAAAAAAAAAAAAB';");
            source.processEvent(update);

            source.processEvent(getCommitLogMinerEventRow(103, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchSchemaChangeEvent(any(), any(), any(), any());
            Mockito.verify(dispatcher, Mockito.times(1))
                    .dispatchDataChangeEvent(any(), any(), argThat(emitter -> emitter.getOperation() == Operation.UPDATE));
        }
    }

    private void assertSchemaChangeIsAppliedOnceWhenRereadAfterAnotherTransactionEnds(boolean rollback) throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(102, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(103, TRANSACTION_ID_2));
            source.processEvent(endLogMinerEventRow(rollback, 104, TRANSACTION_ID_2));

            // The next mining step reads again from the start of the transaction in progress, after the checkpoint
            // of the other transaction's end
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(102, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(103, TRANSACTION_ID_2));
            source.processEvent(endLogMinerEventRow(rollback, 104, TRANSACTION_ID_2));
            source.processEvent(getCommitLogMinerEventRow(105, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchSchemaChangeEvent(any(), any(), any(), any());
            Mockito.verify(dispatcher, Mockito.times(rollback ? 0 : 1)).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    private void assertSchemaChangeIsAppliedAfterRestartWhenAnotherTransactionEndedBeforeItsCommit(boolean rollback) throws Exception {
        // The offsets of a stop after the other transaction ended, while the schema change's transaction was in progress
        offsetContext.getCommitScn().recordCheckpoint(endLogMinerEventRow(rollback, 104, TRANSACTION_ID_2));
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getDdlLogMinerEventRow(101, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(102, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(103, TRANSACTION_ID_2));
            source.processEvent(endLogMinerEventRow(rollback, 104, TRANSACTION_ID_2));
            source.processEvent(getCommitLogMinerEventRow(105, TRANSACTION_ID_1, 1));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchSchemaChangeEvent(any(), any(), any(), any());
            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "SYS      | 12345 | ALTER TABLE \"DEBEZIUM\".\"TEST_TABLE\" DROP COLUMN \"ID\"                      | false",
            "SYSTEM   | 12345 | ALTER TABLE \"DEBEZIUM\".\"TEST_TABLE\" ADD (D NUMBER)                          | false",
            "SYS      | 12345 | ALTER TABLE \"DEBEZIUM\".\"TEST_TABLE\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS | true",
            // the statement of a table that was dropped, one with the same name is known
            "SYS      |   999 | ALTER TABLE \"DEBEZIUM\".\"TEST_TABLE\" DROP COLUMN \"ID\"                      | true"
    })
    @FixFor("debezium/dbz#3365")
    void shouldNotKeepColumnOrderKnownAfterSkippedDdl(String userName, long objectId, String ddl, boolean known) throws Exception {
        try (var source = getChangeEventSource(getRecoveryConfig("DEBEZIUM\\.TEST_TABLE").build())) {
            registerTableWithObjectId("TEST_TABLE", 12345L);
            final LogMinerEventRow row = getDdlLogMinerEventRow(95, TRANSACTION_ID_1);
            Mockito.when(row.getRedoSql()).thenReturn(ddl);
            Mockito.when(row.getUserName()).thenReturn(userName);
            Mockito.when(row.getObjectId()).thenReturn(objectId);

            // the partition is otherwise set when the streaming starts
            final Field field = AbstractLogMinerStreamingChangeEventSource.class.getDeclaredField("partition");
            field.setAccessible(true);
            field.set(source, new OraclePartition("server", "ORCLPDB1"));

            source.processEvent(row);

            assertThat(schema.isColumnOrderKnown(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE"))).isEqualTo(known);
        }
    }

    private LogMinerEventRow endLogMinerEventRow(boolean rollback, long scn, String transactionId) {
        return rollback ? getRollbackLogMinerEventRow(scn, transactionId, 1) : getCommitLogMinerEventRow(scn, transactionId, 1);
    }

    private static final String RECYCLE_BIN_NAME = "BIN$AbCdEfGhIjKlMnOpQrStUw==$0";

    private void refreshTableWithObjectId(String tableName, Long objectId) {
        final TableEditor editor = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(new TableId(CATALOG_NAME, "DEBEZIUM", tableName))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("VARCHAR2(50)").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").type("VARCHAR2(50)").create());
        if (objectId != null) {
            editor.addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create());
            editor.addAttribute(incarnationAttribute(INCARNATION));
        }
        schema.refresh(editor.create());
    }

    private static Attribute incarnationAttribute(String incarnation) {
        return Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID_INCARNATION).value(incarnation).create();
    }

    private Configuration.Builder getExcludeListConfig() {
        return getConfig().with(OracleConnectorConfig.TABLE_EXCLUDE_LIST, "DEBEZIUM\\.DBZ_TMP_.*");
    }

    /**
     * Creates an INSERT row of a dropped table, which LogMiner names as {@code BIN$...} (recycle bin) or
     * {@code UNKNOWN.OBJ# <id>} (purged), with a dictionary mismatch status.
     */
    private LogMinerEventRow getDroppedTableInsertLogMinerEventRow(long scn, String transactionId, String schemaName, String tableName, long objectId) {
        final AtomicReference<TableId> tableId = new AtomicReference<>(new TableId(CATALOG_NAME, schemaName, tableName));
        final LogMinerEventRow row = getInsertLogMinerEventRow(scn, transactionId, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Test'");
        // the table identifier is held in a reference so that the row observes the identifier the streaming source resolves
        Mockito.when(row.getTableId()).thenAnswer(invocation -> tableId.get());
        Mockito.doAnswer(invocation -> {
            tableId.set(invocation.getArgument(0));
            return null;
        }).when(row).setTableId(any());
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getObjectId()).thenReturn(objectId);
        Mockito.when(row.getDataObjectId()).thenReturn(objectId);
        Mockito.when(row.hasErrorStatus()).thenReturn(true);
        Mockito.when(row.getStatus()).thenReturn(2);
        Mockito.when(row.getInfo()).thenReturn("Dictionary Mismatch");
        return row;
    }

    /**
     * Creates a SELECT_LOB_LOCATOR row of a table that was purged, for which LogMiner cannot reconstruct the redo, which
     * it reports as "Dictionary Version Mismatch" without the row and the column.
     */
    private LogMinerEventRow getDroppedTableLobLocatorLogMinerEventRow(long scn, String transactionId, long objectId) {
        final LogMinerEventRow row = getDroppedTableInsertLogMinerEventRow(scn, transactionId, "UNKNOWN", "OBJ# " + objectId, objectId);
        Mockito.when(row.getEventType()).thenReturn(EventType.SELECT_LOB_LOCATOR);
        Mockito.when(row.getOperation()).thenReturn("SEL_LOB_LOCATOR");
        Mockito.when(row.getRedoSql()).thenReturn("Dictionary Version Mismatch");
        return row;
    }

    /**
     * Creates a SELECT_LOB_LOCATOR row of a table that exists. LogMiner reports it with an error status as well, because
     * the redo cannot be executed as it is, but under the name of the table and with the row and the column.
     */
    private LogMinerEventRow getExistingTableLobLocatorLogMinerEventRow(long scn, String transactionId, String tableName, long objectId) {
        final LogMinerEventRow row = getDroppedTableLobLocatorLogMinerEventRow(scn, transactionId, objectId);
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getInfo()).thenReturn("LOB sql_redo not re-executable");
        Mockito.when(row.getRedoSql()).thenReturn("DECLARE \n loc_c CLOB; \n buf_c VARCHAR2(6174); \n loc_b BLOB; \n buf_b RAW(6174); \n loc_nc NCLOB; \n"
                + " buf_nc NVARCHAR2(6174); \nBEGIN\n select \"DATA\" into loc_b from \"DEBEZIUM\".\"" + tableName + "\" where \"ID\" = '1' for update;");
        return row;
    }

    private void registerLobTableWithObjectId(String tableName, long objectId) {
        schema.refresh(OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("VARCHAR2(50)").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").type("BLOB").jdbcType(Types.BLOB).create())
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create())
                .addAttribute(incarnationAttribute(INCARNATION))
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER).value("MATCHES").create())
                .create());
    }

    /**
     * A drop that the recovery of the schema history does not apply must be executed when the streaming reads it again,
     * otherwise the dropped table stays in the model.
     */
    @Test
    @FixFor("debezium/dbz#3365")
    void shouldExecuteDropThatTheHistoryRecoveryDoesNotApply() throws Exception {
        final String[] commitScns = { null, "90:1:0b000b00", "95:1:0b000b00", "95:1:" + TRANSACTION_ID_1, "100:1:" + TRANSACTION_ID_1,
                "150:1:0b000b00", "150:2:0b000b00", "150:1:0b000b00,90:2:0c000c00" };
        final Object[][] transactions = { { null, null }, { TRANSACTION_ID_1, 0L }, { TRANSACTION_ID_1, 1L }, { TRANSACTION_ID_2, 5L } };
        final Configuration config = getRecoveryConfig("DEBEZIUM\\.TEST_TABLE").build();
        for (String commitScn : commitScns) {
            for (int thread = 1; thread <= 2; thread++) {
                for (Object[] transaction : transactions) {
                    after();
                    before();
                    Mockito.when(offsetContext.getCommitScn()).thenReturn(CommitScn.valueOf(commitScn));
                    Mockito.when(offsetContext.getTransactionId()).thenReturn((String) transaction[0]);
                    Mockito.when(offsetContext.getTransactionSequence()).thenReturn((Long) transaction[1]);

                    final Map<String, Object> position = Map.of(SourceInfo.SCN_KEY, "95", OracleDatabaseSchema.DROP_SCN_POSITION_KEY, true,
                            OracleDatabaseSchema.DROP_REDO_THREAD_KEY, thread, SourceInfo.TXID_KEY, TRANSACTION_ID_1, SourceInfo.TXSEQ_KEY, 1L);
                    final Map<String, Object> offsets = new HashMap<>();
                    offsets.put(SourceInfo.SCN_KEY, "50");
                    offsets.put(SourceInfo.COMMIT_SCN_KEY, commitScn);
                    offsets.put(SourceInfo.TXID_KEY, transaction[0]);
                    offsets.put(SourceInfo.TXSEQ_KEY, transaction[1]);
                    offsets.values().removeIf(Objects::isNull);
                    final boolean applied = new BufferedLogMinerAdapter(new OracleConnectorConfig(config)).getHistoryRecordComparator()
                            .isAtOrBefore(new HistoryRecord(Map.of(), position, null, null, null, null, null),
                                    new HistoryRecord(Map.of(), offsets, null, null, null, null, null));

                    try (var source = getChangeEventSource(config)) {
                        final LogMinerEventRow drop = getDdlLogMinerEventRow(95, TRANSACTION_ID_1);
                        Mockito.when(drop.getRedoSql()).thenReturn("DROP TABLE \"DEBEZIUM\".\"TEST_TABLE\"");
                        source.processEvent(getStartLogMinerEventRow(94, TRANSACTION_ID_1));
                        source.processEvent(drop);
                        source.processEvent(getCommitLogMinerEventRow(100, TRANSACTION_ID_1, thread));
                    }
                    final boolean executed = Mockito.mockingDetails(dispatcher).getInvocations().stream()
                            .anyMatch(invocation -> invocation.getMethod().getName().equals("dispatchSchemaChangeEvent"));

                    assertThat(applied || executed)
                            .as("commit_scn %s, thread %s, transaction %s/%s", commitScn, thread, transaction[0], transaction[1])
                            .isTrue();
                }
            }
        }
    }

    /** Removes the table as the recovery of the schema history does it */
    private void removeTable(String tableName) throws Exception {
        final TableId tableId = TableId.parse("ORCLPDB1.DEBEZIUM." + tableName);
        final Method removeSchema = OracleDatabaseSchema.class.getDeclaredMethod("removeSchema", TableId.class);
        removeSchema.setAccessible(true);
        removeSchema.invoke(schema, tableId);
        schema.getTables().removeTable(tableId);
    }

    private void registerTableWithObjectId(String tableName, long objectId) {
        schema.refresh(OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("VARCHAR2(50)").create())
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_OBJECT_ID).value(objectId).create())
                .addAttribute(incarnationAttribute(INCARNATION))
                .addAttribute(Attribute.editor().name(OracleDatabaseSchema.ATTRIBUTE_COLUMN_ORDER).value("MATCHES").create())
                .create());
    }

    private Configuration.Builder getPhysicalStandbyConfig() {
        // An include list is required so that an object-id based table name is not treated as captured.
        return getConfig()
                .with(OracleConnectorConfig.TABLE_INCLUDE_LIST, "DEBEZIUM\\.TEST_TABLE")
                .with(OracleConnectorConfig.CAPTURE_MODE, "physical_standby")
                .with(OracleConnectorConfig.LOG_MINING_ARCHIVE_LOG_ONLY_MODE, true)
                .with(OracleConnectorConfig.LOG_MINING_STRATEGY, "dictionary_from_file")
                .with(OracleConnectorConfig.LOG_MINING_PATH_DICTIONARY, "/opt/oracle/dictionary.ora");
    }

    /**
     * Creates an INSERT row for an object the mining dictionary cannot describe, which LogMiner names as
     * {@code UNKNOWN.OBJ# <id>}. The table identifier is held in a reference so that the mocked row observes
     * the identifier the streaming source resolves for it.
     */
    private LogMinerEventRow getUnresolvableInsertLogMinerEventRow(long scn, String transactionId, long objectId) {
        return getUnresolvableInsertLogMinerEventRow(scn, transactionId, objectId, objectId);
    }

    private LogMinerEventRow getUnresolvableInsertLogMinerEventRow(long scn, String transactionId, long objectId, long dataObjectId) {
        final AtomicReference<TableId> tableId = new AtomicReference<>(new TableId(CATALOG_NAME, "UNKNOWN", "OBJ# " + objectId));
        final LogMinerEventRow row = getInsertLogMinerEventRow(scn, transactionId, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Test'");
        Mockito.when(row.getTableId()).thenAnswer(invocation -> tableId.get());
        Mockito.when(row.getTableName()).thenAnswer(invocation -> tableId.get().table());
        Mockito.doAnswer(invocation -> {
            tableId.set(invocation.getArgument(0));
            return null;
        }).when(row).setTableId(any());
        Mockito.when(row.getObjectId()).thenReturn(objectId);
        Mockito.when(row.getDataObjectId()).thenReturn(dataObjectId);
        return row;
    }

    private void assertOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesCache(Configuration config) throws Exception {
        if (!isTransactionAbandonmentSupported()) {
            return;
        }

        try (var source = getChangeEventSource(config)) {
            // The mined row is the commit of an unknown transaction, which leaves the checkpoint unchanged
            final BufferedStreamingChangeEventSource mock = spyWithMinedRows(source, commitRow(260, XID_1));

            mock.processEvent(getStartLogMinerEventRow(90, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(95, TRANSACTION_ID_1));
            mock.processEvent(getCommitLogMinerEventRow(100, TRANSACTION_ID_1, 1));
            mock.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_2));
            mock.processEvent(getInsertLogMinerEventRow(201, TRANSACTION_ID_2));
            mock.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_2, 1));

            mock.process(Scn.valueOf(240), Scn.valueOf(300));

            Mockito.verify(offsetContext).setScn(Scn.valueOf(250));
            Mockito.verify(offsetContext, Mockito.never()).setScn(Scn.valueOf(100));
        }
    }

    private static void assertTransactionEvents(LogMinerTransactionCache cache, int expected) {
        // The running count must always match the events of the cached transactions
        final int cachedEvents = cache.streamTransactionsAndReturn(stream -> stream.mapToInt(cache::getTransactionEventCount).sum());
        assertThat(cachedEvents).isEqualTo(expected);
        assertThat(cache.getTransactionEvents()).isEqualTo(expected);
    }

    private OracleDatabaseSchema createOracleDatabaseSchema() throws Exception {
        Configuration configuration = getConfig().build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(configuration);
        final TopicNamingStrategy topicNamingStrategy = SchemaTopicNamingStrategy.create(connectorConfig);
        final SchemaNameAdjuster schemaNameAdjuster = connectorConfig.schemaNameAdjuster();
        final OracleConnection connection = connectionFactory.mainConnection();
        final OracleValueConverters converters = connectorConfig.getAdapter().getValueConverter(connectorConfig, connection,
                new OracleDatabaseSettings(CharacterSet.make(CharacterSet.AL32UTF8_CHARSET), CharacterSet.make(CharacterSet.UTF8_CHARSET), false, false));
        final OracleDefaultValueConverter defaultValueConverter = new OracleDefaultValueConverter(converters, connection);
        final TableNameCaseSensitivity sensitivity = connectorConfig.getAdapter().getTableNameCaseSensitivity(connection);

        final OracleDatabaseSchema schema = new OracleDatabaseSchema(connectorConfig,
                converters,
                defaultValueConverter,
                schemaNameAdjuster,
                topicNamingStrategy,
                sensitivity,
                new CustomConverterRegistry(emptyList()),
                new OracleTaskContext(configuration, connectorConfig));
        // as read by the streaming source when it prepares its session
        schema.setDatabaseIncarnation(INCARNATION, null);

        Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                .create();

        schema.refresh(table);

        // Typed columns: the field-name cache compares columns by type and the first table's are typeless
        Table secondTable = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE2"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("VARCHAR2(50)").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").type("VARCHAR2(50)").create())
                .create();

        schema.refresh(secondTable);
        return schema;
    }

    private OracleConnectionFactory createOracleConnectionFactory(boolean singleOptionalValueThrowException) throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true);
        Mockito.when(rs.getFloat(1)).thenReturn(2.f);

        final PreparedStatement stmt = Mockito.mock(PreparedStatement.class);
        Mockito.when(stmt.executeQuery()).thenReturn(rs);

        final Connection conn = Mockito.mock(Connection.class);
        Mockito.when(conn.prepareStatement(Mockito.any())).thenReturn(stmt);

        OracleConnection connection = Mockito.mock(OracleConnection.class);
        Mockito.when(connection.connection(Mockito.anyBoolean())).thenReturn(conn);
        Mockito.when(connection.connection()).thenReturn(conn);
        if (!singleOptionalValueThrowException) {
            Mockito.when(connection.singleOptionalValue(anyString(), any())).thenReturn(BigInteger.TWO);
        }
        else {
            Mockito.when(connection.singleOptionalValue(anyString(), any()))
                    .thenThrow(new SQLException("ORA-01555 Snapshot too old", null, 1555));
        }
        Mockito.when(connection.isArchiveLogDestinationValid(eq("LOG_ARCHIVE_DEST_1"))).thenReturn(true);
        Mockito.when(connection.getDatabaseIncarnation()).thenReturn(DATABASE_INCARNATION);

        final OracleConnectionFactory factory = Mockito.mock(StandardOracleConnectionFactory.class);
        Mockito.when(factory.mainConnection()).thenReturn(connection);
        Mockito.when(factory.streamingConnectionFactory()).thenReturn(factory);

        return factory;
    }

    private LogMinerStreamingChangeEventSourceMetrics createMetrics(OracleDatabaseSchema schema) throws Exception {
        final Configuration config = getConfig().build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        final OracleTaskContext taskContext = new OracleTaskContext(config, connectorConfig);

        final ChangeEventQueue<DataChangeEvent> queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(Duration.of(DEFAULT_MAX_QUEUE_SIZE, ChronoUnit.MILLIS))
                .pollDispatchInterval(Duration.of(DEFAULT_POLL_DISPATCH_INTERVAL_MILLIS, ChronoUnit.MILLIS))
                .maxBatchSize(DEFAULT_MAX_BATCH_SIZE)
                .maxQueueSize(DEFAULT_MAX_QUEUE_SIZE)
                .queueProvider(createDefaultQueueProvider(DEFAULT_MAX_QUEUE_SIZE))
                .build();

        return new LogMinerStreamingChangeEventSourceMetrics(taskContext, queue, null, connectorConfig, java.util.Collections::emptyList);
    }

    private static DefaultQueueProvider<DataChangeEvent> createDefaultQueueProvider(int maxQueueSize) {
        DefaultQueueProvider<DataChangeEvent> provider = new DefaultQueueProvider<>();
        provider.configure(java.util.Map.of("max.queue.size", String.valueOf(maxQueueSize)));
        return provider;
    }

    private LogMinerEventRow getStartLogMinerEventRow(long scn, String transactionId) {
        return getStartLogMinerEventRow(scn, transactionId, Instant.now());
    }

    private static LogMinerEventRow mockLogMinerEventRow() {
        final LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.doAnswer(invocation -> {
            Mockito.doReturn(invocation.getArgument(0)).when(row).getTransactionId();
            return null;
        }).when(row).setTransactionId(anyString());
        return row;
    }

    private LogMinerEventRow getStartLogMinerEventRow(long scn, String transactionId, Instant changeTime) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.START);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(changeTime);
        return row;
    }

    private LogMinerEventRow getCommitLogMinerEventRow(long scn, String transactionId) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.COMMIT);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        return row;
    }

    private LogMinerEventRow getCommitLogMinerEventRow(long scn, String transactionId, int thread) {
        final LogMinerEventRow row = getCommitLogMinerEventRow(scn, transactionId);
        Mockito.when(row.getThread()).thenReturn(thread);
        return row;
    }

    private LogMinerEventRow getRollbackLogMinerEventRow(long scn, String transactionId) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.ROLLBACK);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        return row;
    }

    private LogMinerEventRow getRollbackLogMinerEventRow(long scn, String transactionId, int thread) {
        final LogMinerEventRow row = getRollbackLogMinerEventRow(scn, transactionId);
        Mockito.when(row.getThread()).thenReturn(thread);
        return row;
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId) {
        return getInsertLogMinerEventRow(scn, transactionId, Instant.now());
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId, Instant changeTime) {
        return getInsertLogMinerEventRow(scn, transactionId, changeTime, "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Test'");
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId, Instant changeTime, String tableName, String rowId, String dataValue) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.INSERT);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(changeTime);
        Mockito.when(row.getRowId()).thenReturn(rowId);
        Mockito.when(row.getOperation()).thenReturn("INSERT");
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getRedoSql()).thenReturn("insert into \"DEBEZIUM\".\"%s\"(\"ID\",\"DATA\") values ('1',%s);".formatted(tableName, dataValue));
        Mockito.when(row.getRsId()).thenReturn("A.B.C");
        Mockito.when(row.getTablespaceName()).thenReturn("DEBEZIUM");
        Mockito.when(row.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
        return row;
    }

    private LogMinerEventRow getUnparseableInsertLogMinerEventRow(long scn, String transactionId) {
        final LogMinerEventRow row = getInsertLogMinerEventRow(scn, transactionId);
        Mockito.when(row.getRedoSql()).thenReturn("not a DML statement");
        return row;
    }

    private LogMinerEventRow getUpdateLogMinerEventRow(long scn, String transactionId, Instant changeTime, String tableName, String rowId, String dataValue) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.UPDATE);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(changeTime);
        Mockito.when(row.getRowId()).thenReturn(rowId);
        Mockito.when(row.getOperation()).thenReturn("UPDATE");
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getRedoSql()).thenReturn(
                "update \"DEBEZIUM\".\"%s\" set \"DATA\" = %s where \"ID\" = '1' and ROWID = '%s';".formatted(tableName, dataValue, rowId));
        Mockito.when(row.getRsId()).thenReturn("A.B.C");
        Mockito.when(row.getTablespaceName()).thenReturn("DEBEZIUM");
        Mockito.when(row.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
        return row;
    }

    private LogMinerEventRow getRollbackToSavepointLogMinerEventRow(long scn, String transactionId, Instant changeTime, String tableName, String rowId,
                                                                    String dataValue) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.UPDATE);
        Mockito.when(row.isRollbackFlag()).thenReturn(true);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(changeTime);
        Mockito.when(row.getRowId()).thenReturn(rowId);
        Mockito.when(row.getOperation()).thenReturn("UPDATE");
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getRedoSql()).thenReturn(
                "update \"DEBEZIUM\".\"%s\" set \"DATA\" = %s;".formatted(tableName, dataValue));
        Mockito.when(row.getRsId()).thenReturn("A.B.C");
        Mockito.when(row.getTablespaceName()).thenReturn("DEBEZIUM");
        Mockito.when(row.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
        return row;
    }

    private LogMinerEventRow getInternalLogMinerEventRow(long scn, String transactionId, String rowId, String tableName) {
        LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.INTERNAL);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getRowId()).thenReturn(rowId);
        Mockito.when(row.getOperation()).thenReturn("INTERNAL");
        if (tableName != null) {
            Mockito.when(row.getTableName()).thenReturn(tableName);
            Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        }
        Mockito.when(row.getRsId()).thenReturn("A.B.C");
        return row;
    }

    private LogMinerEventRow getDdlLogMinerEventRow(long scn, String transactionId) {
        final LogMinerEventRow row = mockLogMinerEventRow();
        Mockito.when(row.getEventType()).thenReturn(EventType.DDL);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getThread()).thenReturn(1);
        Mockito.when(row.getRowId()).thenReturn("AAAAAAAAAAAAAAAAAA");
        Mockito.when(row.getTableName()).thenReturn("TEST_TABLE");
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE"));
        Mockito.when(row.getRedoSql()).thenReturn("ALTER TABLE \"DEBEZIUM\".\"TEST_TABLE\" ADD \"DATA2\" VARCHAR2(50);");
        Mockito.when(row.getObjectId()).thenReturn(12345L);
        Mockito.when(row.getRsId()).thenReturn("A.B.C");
        Mockito.when(row.getTablespaceName()).thenReturn("DEBEZIUM");
        Mockito.when(row.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
        return row;
    }

    protected BufferedStreamingChangeEventSource getChangeEventSource(Configuration config) throws InterruptedException {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error)).isTrue();

        final BufferedStreamingChangeEventSource source = new BufferedStreamingChangeEventSource(
                connectorConfig,
                connectionFactory,
                dispatcher,
                schema,
                metrics,
                context,
                offsetContext);

        source.init(offsetContext);

        try {
            source.setCurrentRedoThreadState(buildRedoThreadState(1, "PUBLIC"));
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to set redo thread state", e);
        }

        return source;
    }

    private static RedoThreadState buildRedoThreadState(int threadId, String enabled) {
        return RedoThreadState.builder()
                .thread()
                .threadId(threadId)
                .status("OPEN")
                .enabled(enabled)
                .logGroups(2L)
                .instanceName("ORCLCDB")
                .openTime(Instant.now())
                .currentGroupNumber(1L)
                .currentSequenceNumber(1L)
                .checkpointScn(Scn.valueOf(1))
                .checkpointTime(Instant.now())
                .enabledScn(Scn.valueOf(1))
                .enabledTime(Instant.now())
                .disabledScn(Scn.valueOf(0))
                .disabledTime(null)
                .lastRedoSequenceNumber(1L)
                .lastRedoBlock(1L)
                .lastRedoScn(Scn.valueOf(1))
                .lastRedoTime(Instant.now())
                .conId(0L)
                .build()
                .build();
    }

    private static RedoThreadState buildTwoThreadRedoThreadState(int threadId1, String enabled1, int threadId2, String enabled2) {
        return RedoThreadState.builder()
                .thread()
                .threadId(threadId1)
                .status("OPEN")
                .enabled(enabled1)
                .logGroups(2L)
                .instanceName("ORCLCDB1")
                .openTime(Instant.now())
                .currentGroupNumber(1L)
                .currentSequenceNumber(1L)
                .checkpointScn(Scn.valueOf(1))
                .checkpointTime(Instant.now())
                .enabledScn(Scn.valueOf(1))
                .enabledTime(Instant.now())
                .disabledScn(Scn.valueOf(0))
                .disabledTime(null)
                .lastRedoSequenceNumber(1L)
                .lastRedoBlock(1L)
                .lastRedoScn(Scn.valueOf(1))
                .lastRedoTime(Instant.now())
                .conId(0L)
                .build()
                .thread()
                .threadId(threadId2)
                .status("OPEN")
                .enabled(enabled2)
                .logGroups(2L)
                .instanceName("ORCLCDB2")
                .openTime(Instant.now())
                .currentGroupNumber(1L)
                .currentSequenceNumber(1L)
                .checkpointScn(Scn.valueOf(1))
                .checkpointTime(Instant.now())
                .enabledScn(Scn.valueOf(1))
                .enabledTime(Instant.now())
                .disabledScn(Scn.valueOf(0))
                .disabledTime(null)
                .lastRedoSequenceNumber(1L)
                .lastRedoBlock(1L)
                .lastRedoScn(Scn.valueOf(1))
                .lastRedoTime(Instant.now())
                .conId(0L)
                .build()
                .build();
    }

    private static MinedRow insertRow(long scn, byte[] xid) {
        return new MinedRow(scn, EventType.INSERT, xid, false, "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('" + scn + "','test');", null);
    }

    private static MinedRow commitRow(long scn, byte[] xid) {
        return new MinedRow(scn, EventType.COMMIT, xid, false, "commit;", null);
    }

    private static MinedRow startRow(long scn, byte[] xid) {
        return new MinedRow(scn, EventType.START, xid, false, "set transaction read write;", null);
    }

    /**
     * The exception the Oracle driver raises for the message, with the vendor code of its leading {@code ORA-NNNNN}.
     */
    private static SQLException oracleError(String message) {
        return new SQLException(message, null, Integer.parseInt(message.substring(4, 9)));
    }

    /**
     * The point at which advancing the result set of a mining step fails with the given message.
     */
    private static MinedRow cut(String message) {
        return new MinedRow(0L, null, null, false, message, null);
    }

    private BufferedStreamingChangeEventSource spyWithMinedRows(BufferedStreamingChangeEventSource source, MinedRow... rows) throws Exception {
        return spyWithMinedSteps(source, List.of(rows));
    }

    /**
     * Creates a spy of the source whose consecutive mining steps return the given rows, one list per step.
     */
    @SafeVarargs
    private BufferedStreamingChangeEventSource spyWithMinedSteps(BufferedStreamingChangeEventSource source, List<MinedRow>... steps) throws Exception {
        final BufferedStreamingChangeEventSource mock = Mockito.spy(source);

        final PreparedStatement[] statements = new PreparedStatement[steps.length];
        for (int i = 0; i < steps.length; i++) {
            statements[i] = Mockito.mock(PreparedStatement.class);
            if (!steps[i].isEmpty() && steps[i].get(0).eventType() == null) {
                // A step cut before its first row fails when the query starts
                Mockito.when(statements[i].executeQuery()).thenThrow(oracleError(steps[i].get(0).redoSql()));
            }
            else {
                final ResultSet rs = minedResultSet(steps[i]);
                Mockito.when(statements[i].executeQuery()).thenReturn(rs);
            }
        }
        Mockito.doReturn(statements[0], Arrays.copyOfRange(statements, 1, statements.length, Object[].class))
                .when(mock).createQueryStatement();

        final OracleConnection connection = connectionFactory.mainConnection();
        Mockito.doReturn("CREATE TABLE DEBEZIUM.ABC (ID primary key(9,0), data varchar2(50))")
                .when(connection)
                .getTableMetadataDdl(Mockito.any(TableId.class));

        final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse(TestHelper.getDatabaseName() + ".DEBEZIUM.ABC"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                .setPrimaryKeyNames("ID").create();

        Mockito.doReturn(table)
                .when(mock)
                .dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(Mockito.any(TableId.class));

        return mock;
    }

    private static ResultSet minedResultSet(List<MinedRow> rows) throws SQLException {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        final int[] index = { -1 };
        Mockito.when(rs.next()).thenAnswer(invocation -> {
            if (++index[0] >= rows.size()) {
                return false;
            }
            if (rows.get(index[0]).eventType() == null) {
                // The pass is cut here, see cut(String)
                throw oracleError(rows.get(index[0]).redoSql());
            }
            return true;
        });
        Mockito.when(rs.getString(1)).thenAnswer(invocation -> String.valueOf(rows.get(index[0]).scn()));
        Mockito.when(rs.getString(2)).thenAnswer(invocation -> rows.get(index[0]).redoSql());
        Mockito.when(rs.getInt(3)).thenAnswer(invocation -> rows.get(index[0]).eventType().getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenAnswer(invocation -> {
            final LocalDateTime changeTime = rows.get(index[0]).changeTime();
            return Timestamp.valueOf(changeTime == null ? LocalDateTime.now() : changeTime);
        });
        // Every mined row carries an XID
        Mockito.when(rs.getBytes(5)).thenAnswer(invocation -> rows.get(index[0]).xid());
        Mockito.when(rs.getString(7)).thenAnswer(invocation -> rows.get(index[0]).eventType() == EventType.COMMIT ? null : "ABC");
        Mockito.when(rs.getString(8)).thenAnswer(invocation -> rows.get(index[0]).eventType() == EventType.COMMIT ? null : "DEBEZIUM");
        Mockito.when(rs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAB");
        Mockito.when(rs.getInt(11)).thenAnswer(invocation -> rows.get(index[0]).rollback() ? 1 : 0);
        return rs;
    }

    /**
     * A row returned by a mining step, with the current time as its change time unless one is given.
     */
    private record MinedRow(long scn, EventType eventType, byte[] xid, boolean rollback, String redoSql, LocalDateTime changeTime) {
        MinedRow at(LocalDateTime time) {
            return new MinedRow(scn, eventType, xid, rollback, redoSql, time);
        }
    }

    // Helper class that permits exposing some protected methods for mocking
    protected static class BufferedStreamingChangeEventSource extends BufferedLogMinerStreamingChangeEventSource {

        private final ChangeEventSourceContext context;

        /** The recycle bin that the source asks for the original table of a recycle bin name */
        final Map<String, TableId> recycleBin = new HashMap<>();
        /** The object id of the table that the recycle bin reports */
        Long recycleBinObjectId;
        boolean recycleBinPartitionedHeap = true;
        int recycleBinQueries;
        SQLException recycleBinFailure;
        long now = 1_000_000L;
        /** The connection, in the pluggable database, that reads its incarnation */
        final OracleConnection lookup = Mockito.mock(OracleConnection.class);

        public BufferedStreamingChangeEventSource(
                                                  OracleConnectorConfig connectorConfig,
                                                  OracleConnectionFactory connectionFactory,
                                                  EventDispatcher<OraclePartition, TableId> dispatcher,
                                                  OracleDatabaseSchema schema,
                                                  LogMinerStreamingChangeEventSourceMetrics metrics,
                                                  ChangeEventSourceContext context,
                                                  OracleOffsetContext offsetContext) {
            super(connectorConfig, connectionFactory, dispatcher, null, Clock.SYSTEM, schema, connectorConfig.getJdbcConfig(), metrics);
            this.context = context;
            try {
                Mockito.when(lookup.getPdbIncarnation()).thenReturn(PDB_INCARNATION);
            }
            catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        protected OracleConnection getLookupConnection() {
            return lookup;
        }

        @Override
        public boolean startMiningSession(Scn startScn, Scn endScn, int attempts) throws SQLException {
            // Necessary for mock purposes only
            return super.startMiningSession(startScn, endScn, attempts);
        }

        @Override
        public void prepareJdbcConnection(boolean closeAndReconnect) throws SQLException {
            // Necessary for mock purposes only
            super.prepareJdbcConnection(closeAndReconnect);
        }

        @Override
        protected ChangeEventSourceContext getContext() {
            // Necessary for mock purposes only
            return context;
        }

        @Override
        protected Clock getClock() {
            return () -> now;
        }

        @Override
        protected RecycleBinTable queryRecycleBinTable(TableId recycleBinTableId) throws SQLException {
            recycleBinQueries++;
            if (recycleBinFailure != null) {
                throw recycleBinFailure;
            }
            final TableId originalTableId = recycleBin.get(recycleBinTableId.table());
            return originalTableId == null ? null : new RecycleBinTable(originalTableId, recycleBinObjectId, recycleBinPartitionedHeap);
        }

        @Override
        public Table dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(TableId tableId) throws SQLException, InterruptedException {
            // Necessary for mock purposes only
            return super.dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(tableId);
        }

        @Override
        public void processEvent(LogMinerEventRow event) throws SQLException, InterruptedException {
            // Necessary for mock purposes only
            super.processEvent(event);
        }

        @Override
        public boolean isMiningPassIncomplete() {
            // Necessary for assertions only
            return super.isMiningPassIncomplete();
        }

        public void setCurrentRedoThreadState(RedoThreadState state) throws Exception {
            var field = AbstractLogMinerStreamingChangeEventSource.class.getDeclaredField("currentRedoThreadState");
            field.setAccessible(true);
            field.set(this, state);
        }

        public int getDeferredTransactionCount() throws Exception {
            var field = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("deferredTransactions");
            field.setAccessible(true);
            return ((Map<?, ?>) field.get(this)).size();
        }

        @Override
        public void detectRedoThreadTransitions(RedoThreadState newRedoThreadState) {
            super.detectRedoThreadTransitions(newRedoThreadState);
        }
    }
}
