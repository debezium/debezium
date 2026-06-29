/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static io.debezium.config.CommonConnectorConfig.DEFAULT_MAX_BATCH_SIZE;
import static io.debezium.config.CommonConnectorConfig.DEFAULT_MAX_QUEUE_SIZE;
import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
import io.debezium.connector.oracle.StreamingAdapter.TableNameCaseSensitivity;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.jdbc.OracleDatabaseSettings;
import io.debezium.connector.oracle.jdbc.StandardOracleConnectionFactory;
import io.debezium.connector.oracle.junit.SkipWhenAdapterNameIsNot;
import io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.logminer.LogMinerChangeRecordEmitter;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerStreamingChangeEventSource.ProcessResult;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.util.TestHelper;
import io.debezium.doc.FixFor;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.schema.SchemaTopicNamingStrategy;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;

import ch.qos.logback.classic.Level;
import oracle.jdbc.OracleTypes;
import oracle.sql.CharacterSet;

/**
 * Unit tests for deferred transaction start behavior in buffered LogMiner with memory buffer type.
 *
 * @author Debezium Authors
 */
@SkipWhenAdapterNameIsNot(value = SkipWhenAdapterNameIsNot.AdapterName.LOGMINER_BUFFERED)
public class DeferredMemoryStreamingChangeEventSourceTest extends AbstractAsyncEngineConnectorTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeferredMemoryStreamingChangeEventSourceTest.class);

    private static final String TRANSACTION_ID_1 = "1234567890";
    private static final String TRANSACTION_ID_2 = "9876543210";
    private static final String TRANSACTION_ID_3 = "1122334455";

    private ChangeEventSourceContext context;
    private EventDispatcher<OraclePartition, TableId> dispatcher;
    private OracleDatabaseSchema schema;
    private LogMinerStreamingChangeEventSourceMetrics metrics;
    private OracleOffsetContext offsetContext;
    protected OracleConnectionFactory connectionFactory;
    private CommitScn commitScn;

    @BeforeEach
    @SuppressWarnings({ "unchecked" })
    public void before() throws Exception {
        this.context = Mockito.mock(ChangeEventSourceContext.class);
        Mockito.when(this.context.isRunning()).thenReturn(true);

        this.dispatcher = (EventDispatcher<OraclePartition, TableId>) Mockito.mock(EventDispatcher.class);
        this.offsetContext = Mockito.mock(OracleOffsetContext.class);
        this.commitScn = Mockito.spy(CommitScn.valueOf((String) null));
        Mockito.when(this.offsetContext.getCommitScn()).thenReturn(commitScn);
        Mockito.when(this.offsetContext.getSnapshotScn()).thenReturn(Scn.valueOf("1"));
        Mockito.when(this.offsetContext.getScn()).thenReturn(Scn.valueOf("1"));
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

    private Configuration.Builder getConfig() {
        return getConfig(false);
    }

    private Configuration.Builder getConfig(boolean cachePin) {
        return TestHelper.defaultConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.MEMORY)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_CACHE_PIN, cachePin)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, true);
    }

    @Test
    public void testStartEventDoesNotAddTransactionToCache() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testInsertEventPromotesDeferredTransactionToCache() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            assertThat(source.getTransactionCache().isEmpty()).isTrue();

            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
        }
    }

    @Test
    public void testPromotedTransactionRetainsDeferredStartMetadata() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            final Instant startTime = Instant.now().minusSeconds(30);
            final LogMinerEventRow startEvent = getStartLogMinerEventRow(10, TRANSACTION_ID_1, startTime);
            final LogMinerEventRow insertEvent = getInsertLogMinerEventRow(20, TRANSACTION_ID_1, Instant.now());
            Mockito.when(insertEvent.getUserName()).thenReturn(null);
            Mockito.when(insertEvent.getClientId()).thenReturn("client-from-dml");
            Mockito.when(insertEvent.getThread()).thenReturn(7);

            source.processEvent(startEvent);
            source.processEvent(insertEvent);

            final Transaction transaction = source.getTransactionCache().getTransaction(TRANSACTION_ID_1);
            assertThat(transaction).isNotNull();
            assertThat(transaction.getStartScn()).isEqualTo(Scn.valueOf(10));
            assertThat(transaction.getChangeTime()).isEqualTo(startTime);
            assertThat(transaction.getUserName()).isEqualTo(TestHelper.SCHEMA_USER);
            assertThat(transaction.getClientId()).isNull();
            assertThat(transaction.getRedoThreadId()).isEqualTo(1);
        }
    }

    @Test
    @FixFor("debezium/dbz#2577")
    public void testPendingTransactionsIncludeDeferredTransactionsOrderedOldestFirst() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            final Instant deferredStartTime = Instant.now().minusSeconds(30);

            // An active transaction that started after the deferred one
            source.processEvent(getStartLogMinerEventRow(10, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(11, TRANSACTION_ID_1));

            // A deferred transaction with only a start event, never promoted into the cache
            source.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_2, deferredStartTime));

            final List<PendingTransaction> pending = source.getPendingTransactions();

            assertThat(pending).hasSize(2);

            final PendingTransaction deferred = pending.get(0);
            assertThat(deferred.transactionId()).isEqualTo(TRANSACTION_ID_2);
            assertThat(deferred.startScn()).isEqualTo(Scn.valueOf(5));
            assertThat(deferred.changeTime()).isEqualTo(deferredStartTime);
            assertThat(deferred.userName()).isEqualTo(TestHelper.SCHEMA_USER);
            assertThat(deferred.clientId()).isNull();
            assertThat(deferred.redoThreadId()).isEqualTo(1);
            assertThat(deferred.eventCount()).isZero();
            assertThat(deferred.deferred()).isTrue();

            final PendingTransaction active = pending.get(1);
            assertThat(active.transactionId()).isEqualTo(TRANSACTION_ID_1);
            assertThat(active.startScn()).isEqualTo(Scn.valueOf(10));
            assertThat(active.eventCount()).isEqualTo(1);
            assertThat(active.deferred()).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#2576")
    public void testBatchDebugLoggingReportsDeferredTransactionsOnSeparateLine() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(BufferedLogMinerStreamingChangeEventSource.class);
        logInterceptor.setLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class, Level.DEBUG);
        try (var source = getChangeEventSource(getConfig().build())) {
            final ResultSet rs = Mockito.mock(ResultSet.class);
            Mockito.when(rs.next()).thenReturn(false);

            final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
            Mockito.when(ps.executeQuery()).thenReturn(rs);

            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final Instant activeStart = Instant.parse("2024-01-01T10:00:00Z");
            final Instant deferredStart = Instant.parse("2024-01-01T09:00:00Z");
            mock.processEvent(getStartLogMinerEventRow(10, TRANSACTION_ID_1, activeStart));
            mock.processEvent(getInsertLogMinerEventRow(11, TRANSACTION_ID_1));
            mock.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_2, deferredStart));

            mock.process(Scn.valueOf(100), Scn.valueOf(200));

            assertThat(logInterceptor.containsMessage("All active transactions: " + TRANSACTION_ID_1
                    + " (startScn=10, changeTime=" + activeStart + ", userName=" + TestHelper.SCHEMA_USER
                    + ", clientId=null, redoThread=1, events=1)")).isTrue();
            assertThat(logInterceptor.containsMessage("All deferred transactions: " + TRANSACTION_ID_2
                    + " (startScn=5, changeTime=" + deferredStart + ", userName=" + TestHelper.SCHEMA_USER
                    + ", clientId=null, redoThread=1)")).isTrue();
        }
        finally {
            logInterceptor.setLoggerLevel(BufferedLogMinerStreamingChangeEventSource.class, null);
        }
    }

    @Test
    public void testCacheIsEmptyWhenDeferredTransactionIsCommittedWithNoDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            Mockito.verify(commitScn).recordCheckpoint(any(LogMinerEventRow.class));
        }
    }

    @Test
    public void testCacheIsEmptyWhenDeferredTransactionIsRolledBackWithNoDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(2, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(commitScn.getCommitScnForRedoThread(1)).isEqualTo(Scn.valueOf(2));
        }
    }

    @Test
    public void testPartialRollbackMatchesDeferredTransactionByPrefix() throws Exception {
        final String deferredTransactionId = "12345678abcdef01";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, deferredTransactionId));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);

            source.processEvent(getRollbackLogMinerEventRow(2, "12345678ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialRollbackWithMultipleDeferredMatchesRollsBackLatestAndPrunesStale() throws Exception {
        final String staleTransactionId = "12345678aaaaaaaa";
        final String activeTransactionId = "12345678bbbbbbbb";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, staleTransactionId));
            source.processEvent(getStartLogMinerEventRow(20, activeTransactionId));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);

            source.processEvent(getRollbackLogMinerEventRow(30, "12345678ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getOldestDeferredTransactionStartScn()).isEqualTo(Scn.NULL);
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialRollbackWithCachedAndDeferredMatchesRollsBackLatestCachedAndPrunesStaleDeferred() throws Exception {
        final String staleTransactionId = "12345678aaaaaaaa";
        final String activeTransactionId = "12345678bbbbbbbb";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, staleTransactionId));
            source.processEvent(getStartLogMinerEventRow(20, activeTransactionId));
            source.processEvent(getInsertLogMinerEventRow(21, activeTransactionId));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);
            assertThat(source.getTransactionCache().containsTransaction(activeTransactionId)).isTrue();

            source.processEvent(getRollbackLogMinerEventRow(30, "12345678ffffffff"));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(source.getDeferredTransactionCount()).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialRollbackWithLatestDeferredMatchDoesNotTouchOlderCachedTransaction() throws Exception {
        final String cachedTransactionId = "12345678aaaaaaaa";
        final String deferredTransactionId = "12345678bbbbbbbb";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, cachedTransactionId));
            source.processEvent(getInsertLogMinerEventRow(11, cachedTransactionId));
            source.processEvent(getStartLogMinerEventRow(20, deferredTransactionId));

            source.processEvent(getRollbackLogMinerEventRow(30, "12345678ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getTransactionCache().containsTransaction(cachedTransactionId)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialCommitRemovesMatchingDeferredTransaction() throws Exception {
        final String deferredTransactionId = "12345678abcdef01";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, deferredTransactionId));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);

            source.processEvent(getCommitLogMinerEventRow(2, "12345678ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            Mockito.verify(commitScn).recordCheckpoint(any(LogMinerEventRow.class));
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialCommitPrunesAllStaleDeferredMatches() throws Exception {
        final String staleTransactionId = "12345678aaaaaaaa";
        final String activeTransactionId = "12345678bbbbbbbb";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, staleTransactionId));
            source.processEvent(getStartLogMinerEventRow(20, activeTransactionId));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);

            source.processEvent(getCommitLogMinerEventRow(30, "12345678ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getOldestDeferredTransactionStartScn()).isEqualTo(Scn.NULL);
        }
    }

    @Test
    @FixFor("debezium/dbz#2531")
    public void testPartialCommitDoesNotTouchCachedTransaction() throws Exception {
        final String cachedTransactionId = "12345678aaaaaaaa";

        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(10, cachedTransactionId));
            source.processEvent(getInsertLogMinerEventRow(11, cachedTransactionId));

            source.processEvent(getCommitLogMinerEventRow(30, "12345678ffffffff"));

            assertThat(source.getTransactionCache().containsTransaction(cachedTransactionId)).isTrue();
        }
    }

    @Test
    public void testCacheIsEmptyWhenDeferredTransactionIsCommittedAfterDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testCacheIsEmptyWhenDeferredTransactionIsRolledBackAfterDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getRollbackLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_1);
        }
    }

    @Test
    public void testCacheIsNotEmptyWhenFirstDeferredTransactionIsRolledBackAndSecondHasDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(4, TRANSACTION_ID_2));
            source.processEvent(getRollbackLogMinerEventRow(5, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().isEmpty()).isFalse();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_1)).isNull();
            assertThat(source.getTransactionCache().getTransaction(TRANSACTION_ID_2)).isNotNull();
            assertThat(metrics.getRolledBackTransactionIds()).containsExactly(TRANSACTION_ID_1);
        }
    }

    @Test
    public void testMiningWindowIsNotPinnedByCachedTransactions() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, true, false);
        Mockito.when(rs.getString(1)).thenReturn("101", "200");
        Mockito.when(rs.getString(2)).thenReturn(
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('1','test1');",
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('2','test2');");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.INSERT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getString(7)).thenReturn("ABC");
        Mockito.when(rs.getString(8)).thenReturn("DEBEZIUM");
        Mockito.when(rs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAB", "AAAAAAAAAAAAAAAAAC");
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        // The window advances block-by-block only when buffered transactions are not re-read
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false).build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final OracleConnection mainConnection = connectionFactory.streamingConnectionFactory().mainConnection();
            Mockito.when(mainConnection.getTableMetadataDdl(Mockito.any(TableId.class)))
                    .thenReturn("CREATE TABLE DEBEZIUM.ABC (ID primary key(9,0), data varchar2(50))");

            final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                    .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.ABC"))
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                    .setPrimaryKeyNames("ID").create();

            Mockito.doReturn(table)
                    .when(mock)
                    .dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(Mockito.any(TableId.class));

            // Process a transaction with two DML events in the same mining window.
            // The transaction is promoted to the cache on the first DML.
            // Because there is no START event in the window, the transaction's startScn in the cache
            // is the first DML's SCN (101). In non-deferred mode, the mining window would pin to
            // the oldest transaction (101 - 1 = 100). In deferred mode, it should advance block-by-block
            // because lastProcessedScn (200) is not less than endScn (200), so endScn stays at 200
            // and miningSessionStartScn = 200 - 1 = 199.
            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(199));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(200));
        }
    }

    @Test
    // Verifies the getOldestDeferredTransactionStartScn() helper's lifecycle (add on START,
    // stays min after rollback, NULL when empty). Offset behaviour that consumes this helper
    // is covered by testOffsetScnPinnedToMinOfDeferredAndCachedTransactions.
    public void testOldestDeferredTransactionStartScnLifecycle() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(150, TRANSACTION_ID_2));

            assertThat(source.getOldestDeferredTransactionStartScn()).isEqualTo(Scn.valueOf(100));

            source.processEvent(getRollbackLogMinerEventRow(160, TRANSACTION_ID_2));

            assertThat(source.getOldestDeferredTransactionStartScn()).isEqualTo(Scn.valueOf(100));

            source.processEvent(getRollbackLogMinerEventRow(170, TRANSACTION_ID_1));

            assertThat(source.getOldestDeferredTransactionStartScn()).isEqualTo(Scn.NULL);
        }
    }

    @Test
    public void testOffsetScnPinnedToMinOfDeferredAndCachedTransactions() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("200");
        Mockito.when(rs.getString(2)).thenReturn(
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('3','test3');");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.INSERT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getString(7)).thenReturn("ABC");
        Mockito.when(rs.getString(8)).thenReturn("DEBEZIUM");
        Mockito.when(rs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAD");
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        Mockito.when(commitScn.getMaxCheckpointScn()).thenReturn(Scn.valueOf(500));

        // The window advances block-by-block only when buffered transactions are not re-read
        final Configuration config = getConfig().with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false).build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final OracleConnection mainConnection = connectionFactory.streamingConnectionFactory().mainConnection();
            Mockito.when(mainConnection.getTableMetadataDdl(Mockito.any(TableId.class)))
                    .thenReturn("CREATE TABLE DEBEZIUM.ABC (ID primary key(9,0), data varchar2(50))");

            final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                    .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.ABC"))
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                    .setPrimaryKeyNames("ID").create();

            Mockito.doReturn(table)
                    .when(mock)
                    .dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(Mockito.any(TableId.class));

            // Promote TRANSACTION_ID_1 into the cache with startScn=100
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(110, TRANSACTION_ID_1));

            // Leave TRANSACTION_ID_2 in the deferred map with startScn=150
            source.processEvent(getStartLogMinerEventRow(150, TRANSACTION_ID_2));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);

            // process() triggers calculateNewStartScn. The offset SCN should be
            // min(oldestDeferredScn=150, minCacheScn=100) - 1 = 99, not just 150.
            // The subtract(ONE) matches the non-deferred path so the START event at
            // the oldest SCN is included by the mining query's exclusive SCN > ? bound.
            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));

            Mockito.verify(offsetContext).setScn(Scn.valueOf(99));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(199));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(200));
        }
    }

    @Test
    @FixFor("debezium/dbz#3048")
    public void testOffsetScnAdvancesToRollbackScnWhenRollbackEmptiesDeferredTransactions() throws Exception {
        // The mined row is the commit of an unknown transaction, which leaves the checkpoint unchanged
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("260");
        Mockito.when(rs.getString(2)).thenReturn("commit;");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.COMMIT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        try (var source = getChangeEventSource(getConfig().build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.processEvent(getStartLogMinerEventRow(90, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(95, TRANSACTION_ID_1));
            mock.processEvent(getCommitLogMinerEventRow(100, TRANSACTION_ID_1));

            // A transaction without DML stays in the deferred map until its rollback removes it
            mock.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_2));
            assertThat(mock.getDeferredTransactionCount()).isEqualTo(1);
            mock.processEvent(getRollbackLogMinerEventRow(250, TRANSACTION_ID_2));

            assertThat(mock.getDeferredTransactionCount()).isZero();
            assertThat(mock.getTransactionCache().isEmpty()).isTrue();

            mock.process(Scn.valueOf(240), Scn.valueOf(300));

            Mockito.verify(offsetContext).setScn(Scn.valueOf(250));
            Mockito.verify(offsetContext, Mockito.never()).setScn(Scn.valueOf(100));
        }
    }

    @Test
    public void testMiningWindowIsPinnedByCachedTransactionsWhenCachePinEnabledWithoutReread() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, true, false);
        Mockito.when(rs.getString(1)).thenReturn("101", "200");
        Mockito.when(rs.getString(2)).thenReturn(
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('1','test1');",
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('2','test2');");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.INSERT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getString(7)).thenReturn("ABC");
        Mockito.when(rs.getString(8)).thenReturn("DEBEZIUM");
        Mockito.when(rs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAB", "AAAAAAAAAAAAAAAAAC");
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        final Configuration config = getConfig(true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false)
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final OracleConnection mainConnection = connectionFactory.streamingConnectionFactory().mainConnection();
            Mockito.when(mainConnection.getTableMetadataDdl(Mockito.any(TableId.class)))
                    .thenReturn("CREATE TABLE DEBEZIUM.ABC (ID primary key(9,0), data varchar2(50))");

            final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                    .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.ABC"))
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                    .setPrimaryKeyNames("ID").create();

            Mockito.doReturn(table)
                    .when(mock)
                    .dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(Mockito.any(TableId.class));

            // With cache pin enabled and reread disabled, the mining session pins to the oldest
            // cached transaction (101 - 1 = 100) while readStartScn advances to endScn (200).
            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(100));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(200));
        }
    }

    @Test
    public void testCachePinDoesNotPinOrRereadUnpromotedDeferredTransactionsWhenRereadEnabled() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("200");
        Mockito.when(rs.getString(2)).thenReturn("");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.START.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78, (byte) 0x90 });
        Mockito.when(rs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        Mockito.when(commitScn.getMaxCheckpointScn()).thenReturn(Scn.valueOf(500));

        // Even with reread.transactions=true (the default), unpromoted deferred transactions must NOT
        // pin miningSessionStartScn or readStartScn when cache.pin=true; only offsetScn stays pinned.
        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            assertThat(mock.getTransactionCache().isEmpty()).isTrue();

            final ProcessResult result = mock.process(Scn.valueOf(150), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(199));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(200));
            Mockito.verify(offsetContext).setScn(Scn.valueOf(99));
        }
    }

    @Test
    public void testCachePinRereadsOnlyPromotedTransactionsWhenRereadEnabled() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("200");
        Mockito.when(rs.getString(2)).thenReturn("");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.COMMIT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x22, 0x33, 0x44, 0x55 });
        Mockito.when(rs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            // Unpromoted deferred TX2 is older (startScn=80), promoted TX1 is newer (startScn=120).
            // With cache.pin=true and reread.transactions=true, reread pins to TX1 (119), NOT TX2 (79)!
            mock.processEvent(getStartLogMinerEventRow(80, TRANSACTION_ID_2));
            mock.processEvent(getStartLogMinerEventRow(120, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(130, TRANSACTION_ID_1));

            final ProcessResult result = mock.process(Scn.valueOf(100), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(119));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(119));
        }
    }

    @Test
    public void testHealingPassScheduledWhenPromotedStartScnBelowSessionStart() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);

            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    public void testHealingPassScheduledWhenPromotedStartScnEqualsSessionStart() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(100));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));
        }
    }

    @Test
    public void testNoHealingPassWhenPromotedStartScnAboveSessionStart() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(50));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isFalse();
        }
    }

    @Test
    public void testUnpinnedDeferredModeIsIsolatedFromHealingAndReplayGuard() throws Exception {
        try (var source = getChangeEventSource(getConfig(false).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isFalse();
            assertThat(source.shouldAbortCurrentBatchForTest()).isFalse();

            source.processEvent(getCommitLogMinerEventRow(170, TRANSACTION_ID_1));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
            assertThat(source.getDeferredProcessedTransactionCount()).isZero();
        }
    }

    @Test
    public void testHealingPassWidensBothWindowsWhenRereadDisabled() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("200");
        Mockito.when(rs.getString(2)).thenReturn(
                "insert into \"DEBEZIUM\".\"ABC\"(\"ID\",\"DATA\") values ('3','test3');");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.INSERT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getString(7)).thenReturn("ABC");
        Mockito.when(rs.getString(8)).thenReturn("DEBEZIUM");
        Mockito.when(rs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAD");
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        final Configuration config = getConfig(true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_REREAD_TRANSACTIONS, false)
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final OracleConnection mainConnection = connectionFactory.streamingConnectionFactory().mainConnection();
            Mockito.when(mainConnection.getTableMetadataDdl(Mockito.any(TableId.class)))
                    .thenReturn("CREATE TABLE DEBEZIUM.ABC (ID primary key(9,0), data varchar2(50))");

            final Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                    .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.ABC"))
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                    .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                    .setPrimaryKeyNames("ID").create();

            Mockito.doReturn(table)
                    .when(mock)
                    .dispatchSchemaChangeEventAndGetTableForNewConfiguredTable(Mockito.any(TableId.class));

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(150));
            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));

            assertThat(mock.isHealingPendingForTest()).isTrue();
            assertThat(mock.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));

            final ProcessResult result = mock.process(Scn.valueOf(150), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(source.isHealingPendingForTest()).isFalse();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.NULL);
        }
    }

    @Test
    public void testStartEventResetsAlreadyCachedTransaction() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(110, TRANSACTION_ID_1));

            final Transaction transaction = source.getTransactionCache().getTransaction(TRANSACTION_ID_1);
            assertThat(transaction).isNotNull();
            assertThat(transaction.getNumberOfEvents()).isEqualTo(1);

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));

            assertThat(transaction.getNumberOfEvents()).isZero();
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(1);
        }
    }

    @Test
    public void testCachePinRereadRetainsBufferedEventsBetweenPassesForPendingTransactions() throws Exception {
        final byte[] txBytes = new byte[]{ 0x12, 0x34, 0x56, 0x78, (byte) 0x90 };

        final ResultSet firstRs = Mockito.mock(ResultSet.class);
        Mockito.when(firstRs.next()).thenReturn(true, true, false);
        Mockito.when(firstRs.getString(1)).thenReturn("110", "120");
        Mockito.when(firstRs.getString(2)).thenReturn(
                "",
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('1','Pending');");
        Mockito.when(firstRs.getInt(3)).thenReturn(EventType.START.getValue(), EventType.INSERT.getValue());
        Mockito.when(firstRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(firstRs.getBytes(5)).thenReturn(txBytes, txBytes);
        Mockito.when(firstRs.getString(7)).thenReturn(null, "TEST_TABLE");
        Mockito.when(firstRs.getString(8)).thenReturn(null, "DEBEZIUM");
        Mockito.when(firstRs.getString(10)).thenReturn(null, "AAAAAAAAAAAAAAAAAB");
        Mockito.when(firstRs.getInt(15)).thenReturn(1);

        final ResultSet secondRs = Mockito.mock(ResultSet.class);
        Mockito.when(secondRs.next()).thenReturn(true, true, true, false);
        Mockito.when(secondRs.getString(1)).thenReturn("110", "120", "220");
        Mockito.when(secondRs.getString(2)).thenReturn(
                "",
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('1','Pending');",
                "");
        Mockito.when(secondRs.getInt(3)).thenReturn(
                EventType.START.getValue(),
                EventType.INSERT.getValue(),
                EventType.COMMIT.getValue());
        Mockito.when(secondRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(secondRs.getBytes(5)).thenReturn(txBytes, txBytes, txBytes);
        Mockito.when(secondRs.getString(7)).thenReturn(null, "TEST_TABLE", null);
        Mockito.when(secondRs.getString(8)).thenReturn(null, "DEBEZIUM", null);
        Mockito.when(secondRs.getString(10)).thenReturn(null, "AAAAAAAAAAAAAAAAAB", null);
        Mockito.when(secondRs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(firstRs, secondRs);

        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();
            mock.setCurrentSessionStartScnForTest(Scn.valueOf(100));

            final ProcessResult firstResult = mock.process(Scn.valueOf(100), Scn.valueOf(200));
            assertThat(firstResult.miningSessionStartScn()).isEqualTo(Scn.valueOf(109));
            assertThat(firstResult.readStartScn()).isEqualTo(Scn.valueOf(109));

            // Between passes (when synchronous signals such as log-pending-transactions run),
            // buffered events must remain intact in the cache with events=1 rather than 0.
            assertThat(mock.getTransactionCache().getTransactionEvents()).isEqualTo(1);
            assertThat(mock.getPendingTransactions())
                    .hasSize(1)
                    .allSatisfy(pending -> {
                        assertThat(pending.deferred()).isFalse();
                        assertThat(pending.eventCount()).isEqualTo(1);
                    });

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(109));
            final ProcessResult secondResult = mock.process(Scn.valueOf(109), Scn.valueOf(250));
            assertThat(secondResult.miningSessionStartScn()).isEqualTo(Scn.valueOf(219));
            assertThat(secondResult.readStartScn()).isEqualTo(Scn.valueOf(220));

            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), any());
            assertThat(mock.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testHealingStartResetClearsBufferedEvents() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(105));
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(110, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'First'"));
            source.processEvent(getInsertLogMinerEventRow(120, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Second'"));

            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(2);
            assertThat(source.getTransactionCache().getTransactionEvents()).isEqualTo(2);

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isZero();
            assertThat(source.getTransactionCache().getTransactionEvents()).isZero();
        }
    }

    @Test
    public void testHealingStartResetClearsSavepointRollbackMarkers() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(105));
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(110, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'First'"));
            // In 3.8, a DELETE with ROLLBACK=1 undoes the preceding INSERT and leaves a RollbackToSavepointEvent marker
            source.processEvent(getDeleteRollbackFlagLogMinerEventRow(120, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB"));

            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));

            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isZero();
            assertThat(source.getTransactionCache().getTransactionEvents()).isZero();

            source.processEvent(getInsertLogMinerEventRow(130, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Healed'"));
            source.processEvent(getCommitLogMinerEventRow(140, TRANSACTION_ID_1));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            assertThat(getNewColumnValues(emitterCaptor.getValue())[1]).isEqualTo("Healed");
        }
    }

    @Test
    public void testHealingPassRebuildsMultipleCachedTransactionsWithoutDuplicates() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-initial'"));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(220, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-initial'"));

            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isEqualTo(1);

            source.prepareHealingPassForTest(Scn.valueOf(100));
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-healed'"));
            source.processEvent(getInsertLogMinerEventRow(220, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-healed'"));

            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isEqualTo(1);

            source.processEvent(getCommitLogMinerEventRow(230, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(240, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchTransactionCommittedEvent(any(), any(), any());

            final List<Object[]> emittedPayloads = emitterCaptor.getAllValues().stream()
                    .map(this::getNewColumnValues)
                    .toList();

            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .containsExactlyInAnyOrder("Tx1-healed", "Tx2-healed");
            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .doesNotContain("Tx1-initial", "Tx2-initial");

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testHealingPassRebuildsMultipleTransactionsWithMultiDmlPayloadMarkers() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-initial-1'"));
            source.processEvent(getInsertLogMinerEventRow(211, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx1-initial-2'"));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(220, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAD", "'Tx2-initial-1'"));

            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(2);
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isEqualTo(1);

            source.prepareHealingPassForTest(Scn.valueOf(100));
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-healed-1'"));
            source.processEvent(getInsertLogMinerEventRow(211, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx1-healed-2'"));
            source.processEvent(getInsertLogMinerEventRow(220, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAD", "'Tx2-healed-1'"));

            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(2);
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isEqualTo(1);

            source.processEvent(getCommitLogMinerEventRow(230, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(240, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(3)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchTransactionCommittedEvent(any(), any(), any());

            final List<Object[]> emittedPayloads = emitterCaptor.getAllValues().stream()
                    .map(this::getNewColumnValues)
                    .toList();

            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .containsExactly("Tx1-healed-1", "Tx1-healed-2", "Tx2-healed-1");
            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .doesNotContain("Tx1-initial-1", "Tx1-initial-2", "Tx2-initial-1");

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testHealingPassDoesNotReemitAlreadyCommittedOverlappedTransaction() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-original'"));
            source.processEvent(getCommitLogMinerEventRow(230, TRANSACTION_ID_1));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> originalEmitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), originalEmitterCaptor.capture());
            assertThat(getNewColumnValues(originalEmitterCaptor.getValue())[1]).isEqualTo("Tx1-original");

            Mockito.clearInvocations(dispatcher);

            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-initial'"));

            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(100));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-overlap'"));
            source.processEvent(getCommitLogMinerEventRow(230, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-healed'"));
            source.processEvent(getCommitLogMinerEventRow(250, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> healingEmitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), healingEmitterCaptor.capture());
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchTransactionCommittedEvent(any(), any(), any());

            assertThat(getNewColumnValues(healingEmitterCaptor.getValue())[1]).isEqualTo("Tx2-healed");
            assertThat(getNewColumnValues(healingEmitterCaptor.getValue())[1]).isNotEqualTo("Tx1-overlap");
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testHealingPassDoesNotResurrectCommittedOverlapWithoutReplayCommit() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-original'"));
            source.processEvent(getCommitLogMinerEventRow(230, TRANSACTION_ID_1));

            Mockito.clearInvocations(dispatcher);

            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-initial'"));

            assertThat(source.isHealingPendingForTest()).isTrue();

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-overlap'"));
            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-healed'"));
            source.processEvent(getCommitLogMinerEventRow(250, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            assertThat(getNewColumnValues(emitterCaptor.getValue())[1]).isEqualTo("Tx2-healed");

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testHealingPassDoesNotResurrectRolledBackOverlapWithoutReplayRollback() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-original'"));
            source.processEvent(getRollbackLogMinerEventRow(230, TRANSACTION_ID_1));

            Mockito.clearInvocations(dispatcher);

            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-initial'"));

            assertThat(source.isHealingPendingForTest()).isTrue();

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-overlap'"));
            source.processEvent(getInsertLogMinerEventRow(240, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-healed'"));
            source.processEvent(getCommitLogMinerEventRow(250, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            assertThat(getNewColumnValues(emitterCaptor.getValue())[1]).isEqualTo("Tx2-healed");

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testDeferredProcessedTransactionsArePrunedWhenReplayFloorClears() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(110, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Tx1-original'"));
            source.processEvent(getCommitLogMinerEventRow(120, TRANSACTION_ID_1));

            assertThat(source.getDeferredProcessedTransactionCount()).isEqualTo(1);

            source.pruneDeferredProcessedTransactionsForTest(Scn.NULL);

            assertThat(source.getDeferredProcessedTransactionCount()).isZero();
        }
    }

    @Test
    public void testHealingPromotionAbortsBatchBeforeLaterCommitsAdvanceCommitScn() throws Exception {
        final byte[] tx1Bytes = new byte[]{ 0x12, 0x34, 0x56, 0x78, (byte) 0x90 };
        final byte[] tx2Bytes = new byte[]{ (byte) 0x98, 0x76, 0x54, 0x32, 0x10 };

        final ResultSet unhealedRs = Mockito.mock(ResultSet.class);
        Mockito.when(unhealedRs.next()).thenReturn(true, true, true, true, false);
        Mockito.when(unhealedRs.getString(1)).thenReturn("160", "170", "175", "190");
        Mockito.when(unhealedRs.getString(2)).thenReturn(
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('1','Tx1-unhealed');",
                "",
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('2','Tx2-unhealed');",
                "");
        Mockito.when(unhealedRs.getInt(3)).thenReturn(
                EventType.INSERT.getValue(),
                EventType.START.getValue(),
                EventType.INSERT.getValue(),
                EventType.COMMIT.getValue());
        Mockito.when(unhealedRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(unhealedRs.getBytes(5)).thenReturn(tx1Bytes, tx2Bytes, tx2Bytes, tx2Bytes);
        Mockito.when(unhealedRs.getString(7)).thenReturn("TEST_TABLE", null, "TEST_TABLE", null);
        Mockito.when(unhealedRs.getString(8)).thenReturn("DEBEZIUM", null, "DEBEZIUM", null);
        Mockito.when(unhealedRs.getString(10)).thenReturn("AAAAAAAAAAAAAAAAAB", null, "AAAAAAAAAAAAAAAAAC", null);
        Mockito.when(unhealedRs.getInt(15)).thenReturn(1);

        final ResultSet healedRs = Mockito.mock(ResultSet.class);
        Mockito.when(healedRs.next()).thenReturn(true, true, true, true, true, true, false);
        Mockito.when(healedRs.getString(1)).thenReturn("100", "160", "170", "175", "180", "190");
        Mockito.when(healedRs.getString(2)).thenReturn(
                "",
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('1','Tx1-healed');",
                "",
                "insert into \"DEBEZIUM\".\"TEST_TABLE\"(\"ID\",\"DATA\") values ('2','Tx2-healed');",
                "",
                "");
        Mockito.when(healedRs.getInt(3)).thenReturn(
                EventType.START.getValue(),
                EventType.INSERT.getValue(),
                EventType.START.getValue(),
                EventType.INSERT.getValue(),
                EventType.COMMIT.getValue(),
                EventType.COMMIT.getValue());
        Mockito.when(healedRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(healedRs.getBytes(5)).thenReturn(tx1Bytes, tx1Bytes, tx2Bytes, tx2Bytes, tx1Bytes, tx2Bytes);
        Mockito.when(healedRs.getString(7)).thenReturn(null, "TEST_TABLE", null, "TEST_TABLE", null, null);
        Mockito.when(healedRs.getString(8)).thenReturn(null, "DEBEZIUM", null, "DEBEZIUM", null, null);
        Mockito.when(healedRs.getString(10)).thenReturn(null, "AAAAAAAAAAAAAAAAAB", null, "AAAAAAAAAAAAAAAAAC", null, null);
        Mockito.when(healedRs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(unhealedRs, healedRs);

        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(150));
            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));

            // Pass 1: aborts immediately at SCN 160 without reading TX2's commit at 190
            final ProcessResult firstPass = mock.process(Scn.valueOf(150), Scn.valueOf(200));
            assertThat(firstPass.miningSessionStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(firstPass.readStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(commitScn.getCommitScnForRedoThread(1)).isEqualTo(Scn.NULL);
            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_1)).isZero();

            // Pass 2: healed session starts at 99 and processes both TX1 (commit 180) and TX2 (commit 190)
            mock.setCurrentSessionStartScnForTest(Scn.valueOf(99));
            final ProcessResult secondPass = mock.process(Scn.valueOf(99), Scn.valueOf(200));
            assertThat(secondPass.miningSessionStartScn()).isEqualTo(Scn.valueOf(189));
            assertThat(secondPass.readStartScn()).isEqualTo(Scn.valueOf(190));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchTransactionCommittedEvent(any(), any(), any());

            final List<Object[]> emittedPayloads = emitterCaptor.getAllValues().stream()
                    .map(this::getNewColumnValues)
                    .toList();
            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .containsExactly("Tx1-healed", "Tx2-healed");
        }
    }

    @Test
    public void testDirectCommitIsDeferredWhileTransactionRemainsUnhealed() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Unhealed'"));
            source.processEvent(getCommitLogMinerEventRow(180, TRANSACTION_ID_1));

            Mockito.verify(dispatcher, Mockito.never()).dispatchDataChangeEvent(any(), any(), any());
            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isTrue();

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            assertThat(source.isHealingPendingForTest()).isFalse();
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Healed'"));
            source.processEvent(getCommitLogMinerEventRow(180, TRANSACTION_ID_1));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            assertThat(getNewColumnValues(emitterCaptor.getValue())[1]).isEqualTo("Healed");
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testRollbackCancelsPendingHealingPass() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));
            assertThat(source.isHealingPendingForTest()).isTrue();

            source.processEvent(getRollbackLogMinerEventRow(170, TRANSACTION_ID_1));

            assertThat(source.isHealingPendingForTest()).isFalse();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testAbandonByRetentionCancelsPendingHealingPass() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("200");
        Mockito.when(rs.getString(2)).thenReturn("");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.START.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x11, 0x22, 0x33, 0x44 });
        Mockito.when(rs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        final OracleConnection mainConnection = connectionFactory.streamingConnectionFactory().mainConnection();
        Mockito.when(mainConnection.singleOptionalValue(anyString(), any())).thenReturn(BigInteger.valueOf(150));

        final Configuration config = getConfig(true)
                .with(OracleConnectorConfig.LOG_MINING_TRANSACTION_RETENTION_MS, 3_600_000L)
                .build();

        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1));
            assertThat(mock.isHealingPendingForTest()).isTrue();

            final ProcessResult result = mock.process(Scn.valueOf(150), Scn.valueOf(200));
            assertThat(mock.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(mock.isHealingPendingForTest()).isFalse();
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(199));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(200));
        }
    }

    @Test
    public void testHealingPassPreservesBufferedTruncateEventWhenDdlSkippedOnReplay() throws Exception {
        final Configuration config = getConfig(true)
                .with(OracleConnectorConfig.INCLUDE_SCHEMA_CHANGES, true)
                .build();

        try (var source = getChangeEventSource(config)) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            source.handleTruncateEvent(getDdlLogMinerEventRow(205, TRANSACTION_ID_1, "TEST_TABLE", "TRUNCATE TABLE DEBEZIUM.TEST_TABLE;"));
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Initial'"));

            source.prepareHealingPassForTest(Scn.valueOf(100));
            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            source.processEvent(getStartLogMinerEventRow(200, TRANSACTION_ID_1));
            assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);

            source.processEvent(getInsertLogMinerEventRow(210, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Healed'"));
            source.processEvent(getCommitLogMinerEventRow(215, TRANSACTION_ID_1));
            source.processEvent(getCommitLogMinerEventRow(220, TRANSACTION_ID_2));

            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), any());
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testReplicationMarkerRemovesDeferredAndCancelsHealing() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);
            source.processEvent(getReplicationMarkerLogMinerEventRow(110, TRANSACTION_ID_1));
            assertThat(source.getDeferredTransactionCount()).isZero();

            source.processEvent(getStartLogMinerEventRow(120, TRANSACTION_ID_2));
            source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_2));
            assertThat(source.isHealingPendingForTest()).isTrue();
            source.processEvent(getReplicationMarkerLogMinerEventRow(170, TRANSACTION_ID_2));
            assertThat(source.isHealingPendingForTest()).isFalse();
            assertThat(source.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Test
    public void testUnsupportedAndErrorEventsPromoteDeferredTransactionForHealing() throws Exception {
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
            source.processEvent(getUnsupportedLogMinerEventRow(160, TRANSACTION_ID_1, "TEST_TABLE"));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.isHealingPendingForTest()).isTrue();
            assertThat(source.shouldAbortCurrentBatchForTest()).isTrue();

            source.processEvent(getStartLogMinerEventRow(90, TRANSACTION_ID_2));
            final LogMinerEventRow errorRow = getInsertLogMinerEventRow(165, TRANSACTION_ID_2);
            Mockito.when(errorRow.hasErrorStatus()).thenReturn(true);
            Mockito.when(errorRow.getInfo()).thenReturn("Invalid SQL_REDO");
            source.processEvent(errorRow);

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_2)).isTrue();
            assertThat(source.getHealingStartScnForTest()).isEqualTo(Scn.valueOf(90));
        }
    }

    @Test
    public void testPartialRollbackAndCommitByPrefixRecordMatchedDeferredTransactionsInReplayGuard() throws Exception {
        final String rollbackMatchId = "12345678abcdef01";
        final String commitMatchId = "87654321abcdef02";
        try (var source = getChangeEventSource(getConfig(true).build())) {
            source.processEvent(getStartLogMinerEventRow(100, rollbackMatchId));
            source.processEvent(getRollbackLogMinerEventRow(120, "12345678ffffffff"));

            source.processEvent(getStartLogMinerEventRow(130, commitMatchId));
            source.processEvent(getCommitLogMinerEventRow(140, "87654321ffffffff"));

            assertThat(source.getDeferredTransactionCount()).isZero();
            assertThat(source.getDeferredProcessedTransactionCount()).isEqualTo(2);

            source.processEvent(getStartLogMinerEventRow(100, rollbackMatchId));
            source.processEvent(getStartLogMinerEventRow(130, commitMatchId));
            assertThat(source.getDeferredTransactionCount()).isZero();
        }
    }

    @Test
    public void testHealingPassResetsOrphanCachedTransactionWithoutStartEvent() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(false);
        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            mock.processEvent(getInsertLogMinerEventRow(155, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Orphan-initial'"));
            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);

            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-initial'"));

            final ProcessResult result = mock.process(Scn.valueOf(150), Scn.valueOf(200));
            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(99));

            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_1)).isZero();
            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_2)).isZero();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(99));
            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            mock.processEvent(getInsertLogMinerEventRow(155, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Orphan-healed'"));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-healed'"));
            mock.processEvent(getCommitLogMinerEventRow(170, TRANSACTION_ID_1));
            mock.processEvent(getCommitLogMinerEventRow(180, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(2)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            final List<Object[]> emittedPayloads = emitterCaptor.getAllValues().stream()
                    .map(this::getNewColumnValues)
                    .toList();
            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .containsExactly("Orphan-healed", "Tx2-healed");
        }
    }

    @Test
    public void testHealingPassRespectsWindowMaxMsAndPreservesPreWindowEvents() throws Exception {
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(false);
        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        final Configuration config = getConfig(true)
                .with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, 60_000L)
                .build();

        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            final Instant now = Instant.now();
            final Instant twoHoursAgo = now.minus(Duration.ofHours(2));
            final Instant tenSecondsAgo = now.minusSeconds(10);

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(150));

            mock.processEvent(getStartLogMinerEventRow(50, TRANSACTION_ID_1, twoHoursAgo));
            mock.processEvent(getInsertLogMinerEventRow(60, TRANSACTION_ID_1, twoHoursAgo, "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'PreWindow'"));
            mock.processEvent(getInsertLogMinerEventRow(155, TRANSACTION_ID_1, now, "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'InWindow-initial'"));
            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(2);

            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2, tenSecondsAgo));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_2, now, "TEST_TABLE", "AAAAAAAAAAAAAAAAAD", "'Tx2-initial'"));

            final ProcessResult result = mock.process(Scn.valueOf(150), Scn.valueOf(200));

            assertThat(result.miningSessionStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(result.readStartScn()).isEqualTo(Scn.valueOf(99));

            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);
            assertThat(mock.getBufferedEventCount(TRANSACTION_ID_2)).isZero();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(99));
            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2, tenSecondsAgo));
            mock.processEvent(getInsertLogMinerEventRow(155, TRANSACTION_ID_1, now, "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'InWindow-healed'"));
            mock.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_2, now, "TEST_TABLE", "AAAAAAAAAAAAAAAAAD", "'Tx2-healed'"));
            mock.processEvent(getCommitLogMinerEventRow(170, TRANSACTION_ID_1));
            mock.processEvent(getCommitLogMinerEventRow(180, TRANSACTION_ID_2));

            final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
            Mockito.verify(dispatcher, Mockito.times(3)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
            final List<Object[]> emittedPayloads = emitterCaptor.getAllValues().stream()
                    .map(this::getNewColumnValues)
                    .toList();
            assertThat(emittedPayloads)
                    .extracting(values -> values[1])
                    .containsExactly("PreWindow", "InWindow-healed", "Tx2-healed");
        }
    }

    @Test
    public void testCappedMultiPassHealingRetainsReplayGuardUntilCaughtUpAndClearsWhenIdle() throws Exception {
        final ResultSet emptyRs = Mockito.mock(ResultSet.class);
        Mockito.when(emptyRs.next()).thenReturn(false);

        final ResultSet stepRs = Mockito.mock(ResultSet.class);
        Mockito.when(stepRs.next()).thenReturn(true, false);
        Mockito.when(stepRs.getString(1)).thenReturn("300");
        Mockito.when(stepRs.getString(2)).thenReturn("");
        Mockito.when(stepRs.getInt(3)).thenReturn(EventType.START.getValue());
        Mockito.when(stepRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(stepRs.getBytes(5)).thenReturn(new byte[]{ 0x11, 0x22, 0x33, 0x44 });
        Mockito.when(stepRs.getInt(15)).thenReturn(1);

        final ResultSet catchUpRs = Mockito.mock(ResultSet.class);
        Mockito.when(catchUpRs.next()).thenReturn(true, false);
        Mockito.when(catchUpRs.getString(1)).thenReturn("450");
        Mockito.when(catchUpRs.getString(2)).thenReturn("");
        Mockito.when(catchUpRs.getInt(3)).thenReturn(EventType.ROLLBACK.getValue());
        Mockito.when(catchUpRs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(catchUpRs.getBytes(5)).thenReturn(new byte[]{ 0x11, 0x22, 0x33, 0x44 });
        Mockito.when(catchUpRs.getInt(15)).thenReturn(1);

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(emptyRs, stepRs, catchUpRs);

        try (var source = getChangeEventSource(getConfig(true).build())) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(300));

            mock.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_2));
            mock.processEvent(getStartLogMinerEventRow(380, TRANSACTION_ID_1));
            mock.processEvent(getInsertLogMinerEventRow(385, TRANSACTION_ID_1));
            mock.processEvent(getRollbackLogMinerEventRow(390, TRANSACTION_ID_1));
            assertThat(mock.getDeferredProcessedTransactionCount()).isEqualTo(1);

            mock.processEvent(getInsertLogMinerEventRow(420, TRANSACTION_ID_2));
            final ProcessResult healStart = mock.process(Scn.valueOf(300), Scn.valueOf(420));
            assertThat(healStart.readStartScn()).isEqualTo(Scn.valueOf(99));
            assertThat(mock.getDeferredProcessedTransactionCount()).isEqualTo(1);

            mock.setCurrentSessionStartScnForTest(Scn.valueOf(99));
            mock.abandonTransactionById(TRANSACTION_ID_2);
            final ProcessResult cappedStep = mock.process(Scn.valueOf(99), Scn.valueOf(300));
            assertThat(cappedStep.readStartScn()).isEqualTo(Scn.valueOf(300));
            assertThat(mock.getDeferredProcessedTransactionCount()).isEqualTo(1);

            final ProcessResult caughtUp = mock.process(Scn.valueOf(300), Scn.valueOf(450));
            assertThat(caughtUp.readStartScn()).isEqualTo(Scn.valueOf(450));
            assertThat(mock.getDeferredProcessedTransactionCount()).isZero();
        }
    }

    @Test
    public void testEhcacheAndEmbeddedInfinispanCachesSupportHealingReset() throws Exception {
        final int ehcacheSize = 64 * 1024 * 1024;
        final Configuration ehcacheConfig = getConfig(true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.EHCACHE)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG, TestHelper.getEhcacheGlobalCacheConfig())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_TRANSACTIONS_CONFIG, TestHelper.getEhcacheBasicCacheConfig(ehcacheSize))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_PROCESSED_TRANSACTIONS_CONFIG, TestHelper.getEhcacheBasicCacheConfig(ehcacheSize))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG, TestHelper.getEhcacheBasicCacheConfig(ehcacheSize))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_EVENTS_CONFIG, TestHelper.getEhcacheBasicCacheConfig(ehcacheSize))
                .build();

        final String infinispanGlobalConfig = "<?xml version=\"1.0\"?>" +
                "<infinispan>" +
                "    <threads>" +
                "        <blocking-bounded-queue-thread-pool max-threads=\"4\" name=\"myexec\" keepalive-time=\"10000\" queue-length=\"500\"/>" +
                "    </threads>" +
                "    <cache-container blocking-executor=\"myexec\"/>" +
                "</infinispan>";
        final Configuration infinispanConfig = TestHelper.withDefaultInfinispanCacheConfigurations(
                OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED,
                getConfig(true)
                        .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL, infinispanGlobalConfig)
                        .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED))
                .build();

        for (Configuration bufferConfig : List.of(ehcacheConfig, infinispanConfig)) {
            Mockito.clearInvocations(dispatcher);
            this.commitScn = Mockito.spy(CommitScn.valueOf((String) null));
            Mockito.when(this.offsetContext.getCommitScn()).thenReturn(commitScn);

            try (var source = getChangeEventSource(bufferConfig)) {
                source.setCurrentSessionStartScnForTest(Scn.valueOf(150));

                // First verify that an already-cached transaction whose counter was rewound to 0
                // by a normal reread (resetTransactionToStart) can still be reset cleanly for healing
                // without hitting bounds errors on off-heap event keys.
                source.processEvent(getStartLogMinerEventRow(155, TRANSACTION_ID_2));
                source.processEvent(getInsertLogMinerEventRow(158, TRANSACTION_ID_2, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAC", "'Tx2-reread'"));
                source.getTransactionCache().resetTransactionToStart(source.getTransactionCache().getTransaction(TRANSACTION_ID_2));
                assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isEqualTo(1);

                source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
                source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Initial'"));
                source.processEvent(getDeleteRollbackFlagLogMinerEventRow(165, TRANSACTION_ID_1, "AAAAAAAAAAAAAAAAAB"));
                assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isEqualTo(1);

                source.prepareHealingPassForTest(Scn.valueOf(100));
                assertThat(source.getBufferedEventCount(TRANSACTION_ID_2)).isZero();

                source.processEvent(getStartLogMinerEventRow(100, TRANSACTION_ID_1));
                assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
                assertThat(source.getBufferedEventCount(TRANSACTION_ID_1)).isZero();
                assertThat(source.getTransactionCache().getTransactionEvents()).isZero();

                source.processEvent(getInsertLogMinerEventRow(160, TRANSACTION_ID_1, Instant.now(), "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Healed'"));
                source.processEvent(getCommitLogMinerEventRow(180, TRANSACTION_ID_1));
                source.processEvent(getRollbackLogMinerEventRow(185, TRANSACTION_ID_2));

                final ArgumentCaptor<LogMinerChangeRecordEmitter> emitterCaptor = ArgumentCaptor.forClass(LogMinerChangeRecordEmitter.class);
                Mockito.verify(dispatcher, Mockito.times(1)).dispatchDataChangeEvent(any(), any(), emitterCaptor.capture());
                assertThat(getNewColumnValues(emitterCaptor.getValue())[1]).isEqualTo("Healed");
                assertThat(source.getTransactionCache().isEmpty()).isTrue();
            }
        }
    }

    @Test
    public void testMultipleDeferredTransactionsOnlyPromotedOnDml() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(2, TRANSACTION_ID_2));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();

            source.processEvent(getInsertLogMinerEventRow(3, TRANSACTION_ID_1));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_2)).isFalse();
        }
    }

    @Test
    public void testDeferredTransactionsAreCleanedUpByRetention() throws Exception {
        try (var source = getChangeEventSource(getConfig().build())) {
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);

            source.cleanupDeferredTransactionsForTest(Duration.ofHours(1));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_2)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3126")
    public void testDeferredTransactionsAreCleanedUpByRetentionWhenScnLookupFailsAndCacheIsEmpty() throws Exception {
        this.connectionFactory = createOracleConnectionFactory(true);
        try (var source = getChangeEventSource(getConfig().build())) {
            final Instant now = Instant.now();
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1, now.minus(Duration.ofHours(2))));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2, now.minus(Duration.ofMinutes(10))));
            source.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_3, now));

            assertThat(source.getTransactionCache().isEmpty()).isTrue();
            assertThat(source.getDeferredTransactionCount()).isEqualTo(3);

            final long errorCount = metrics.getErrorCount();
            source.cleanupDeferredTransactionsForTest(Duration.ofHours(1));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_2)).isTrue();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_3)).isTrue();
            assertThat(metrics.getErrorCount()).isEqualTo(errorCount);
        }
    }

    @Test
    @FixFor("debezium/dbz#3126")
    public void testDeferredTransactionsAreCleanedUpByRetentionWhenScnLookupFailsAndCacheIsNotEmpty() throws Exception {
        this.connectionFactory = createOracleConnectionFactory(true);
        try (var source = getChangeEventSource(getConfig().build())) {
            final Instant now = Instant.now();
            // An expired transaction promoted into the cache, older than the expired deferred one
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1, now.minus(Duration.ofHours(3))));
            source.processEvent(getInsertLogMinerEventRow(2, TRANSACTION_ID_1, now.minus(Duration.ofHours(3))));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2, now.minus(Duration.ofHours(2))));
            source.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_3, now));

            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);

            source.cleanupDeferredTransactionsForTest(Duration.ofHours(1));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(1);
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_2)).isFalse();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_3)).isTrue();
            // Deferred cleanup does not abandon cached transactions
            assertThat(source.getTransactionCache().containsTransaction(TRANSACTION_ID_1)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3126")
    public void testDeferredTransactionsAreCleanedUpBySubMinuteRetentionWhenScnLookupFails() throws Exception {
        this.connectionFactory = createOracleConnectionFactory(true);
        try (var source = getChangeEventSource(getConfig().build())) {
            final Instant now = Instant.now();
            source.processEvent(getStartLogMinerEventRow(1, TRANSACTION_ID_1, now.minus(Duration.ofSeconds(45))));
            source.processEvent(getStartLogMinerEventRow(3, TRANSACTION_ID_2, now.minus(Duration.ofSeconds(10))));
            source.processEvent(getStartLogMinerEventRow(5, TRANSACTION_ID_3, now));

            source.cleanupDeferredTransactionsForTest(Duration.ofSeconds(30));

            assertThat(source.getDeferredTransactionCount()).isEqualTo(2);
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_1)).isFalse();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_2)).isTrue();
            assertThat(source.hasDeferredTransaction(TRANSACTION_ID_3)).isTrue();
        }
    }

    @Test
    @FixFor("debezium/dbz#3126")
    public void testOffsetScnIsNotPinnedByExpiredDeferredTransactionWhenScnLookupFails() throws Exception {
        // The mined row is the commit of an unknown transaction, which leaves the checkpoint unchanged
        final ResultSet rs = Mockito.mock(ResultSet.class);
        Mockito.when(rs.next()).thenReturn(true, false);
        Mockito.when(rs.getString(1)).thenReturn("260");
        Mockito.when(rs.getString(2)).thenReturn("commit;");
        Mockito.when(rs.getInt(3)).thenReturn(EventType.COMMIT.getValue());
        Mockito.when(rs.getTimestamp(eq(4), any(Calendar.class))).thenReturn(Timestamp.valueOf(LocalDateTime.now()));
        Mockito.when(rs.getBytes(5)).thenReturn(new byte[]{ 0x12, 0x34, 0x56, 0x78 });

        final PreparedStatement ps = Mockito.mock(PreparedStatement.class);
        Mockito.when(ps.executeQuery()).thenReturn(rs);

        Mockito.when(commitScn.getMaxCheckpointScn()).thenReturn(Scn.valueOf(500));

        this.connectionFactory = createOracleConnectionFactory(true);
        final Configuration config = getConfig()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_RETENTION_MS, Duration.ofHours(1).toMillis())
                .build();
        try (var source = getChangeEventSource(config)) {
            final BufferedStreamingChangeEventSource mock = Mockito.spy(source);
            Mockito.doReturn(ps).when(mock).createQueryStatement();

            // A transaction without DML whose commit or rollback is never seen within the retention period
            mock.processEvent(getStartLogMinerEventRow(90, TRANSACTION_ID_1, Instant.now().minus(Duration.ofHours(2))));
            assertThat(mock.getDeferredTransactionCount()).isEqualTo(1);

            mock.process(Scn.valueOf(240), Scn.valueOf(300));

            assertThat(mock.getDeferredTransactionCount()).isZero();
            Mockito.verify(offsetContext).setScn(Scn.valueOf(500));
            Mockito.verify(offsetContext, Mockito.never()).setScn(Scn.valueOf(89));
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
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

        Table table = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_TABLE"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").create())
                .create();

        Table lobTable = OracleRelationalMetadataFactory.INSTANCE.tableEditor()
                .tableId(TableId.parse("ORCLPDB1.DEBEZIUM.TEST_LOB_TABLE"))
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("ID").type("VARCHAR2(50)").create())
                .addColumn(OracleRelationalMetadataFactory.INSTANCE.columnEditor().name("DATA").type("CLOB").jdbcType(OracleTypes.CLOB).create())
                .setPrimaryKeyNames("ID")
                .create();

        schema.refresh(table);
        schema.refresh(lobTable);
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
                .maxBatchSize(DEFAULT_MAX_BATCH_SIZE)
                .maxQueueSize(DEFAULT_MAX_QUEUE_SIZE)
                .queueProvider(createDefaultQueueProvider(DEFAULT_MAX_QUEUE_SIZE))
                .build();

        return new LogMinerStreamingChangeEventSourceMetrics(taskContext, queue, null, connectorConfig, Collections::emptyList);
    }

    private static DefaultQueueProvider<DataChangeEvent> createDefaultQueueProvider(int maxQueueSize) {
        DefaultQueueProvider<DataChangeEvent> provider = new DefaultQueueProvider<>();
        provider.configure(Map.of("max.queue.size", String.valueOf(maxQueueSize)));
        return provider;
    }

    private LogMinerEventRow getStartLogMinerEventRow(long scn, String transactionId) {
        return getStartLogMinerEventRow(scn, transactionId, Instant.now());
    }

    private LogMinerEventRow getStartLogMinerEventRow(long scn, String transactionId, Instant changeTime) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.START);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(changeTime);
        Mockito.when(row.getUserName()).thenReturn(TestHelper.SCHEMA_USER);
        Mockito.when(row.getClientId()).thenReturn(null);
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getCommitLogMinerEventRow(long scn, String transactionId) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.COMMIT);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getRollbackLogMinerEventRow(long scn, String transactionId) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.ROLLBACK);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId) {
        return getInsertLogMinerEventRow(scn, transactionId, Instant.now());
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId, Instant changeTime) {
        return getInsertLogMinerEventRow(scn, transactionId, changeTime, "TEST_TABLE", "AAAAAAAAAAAAAAAAAB", "'Test'");
    }

    private LogMinerEventRow getInsertLogMinerEventRow(long scn, String transactionId, Instant changeTime, String tableName, String rowId, String dataValue) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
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
        Mockito.when(row.getClientId()).thenReturn(null);
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getDeleteRollbackFlagLogMinerEventRow(long scn, String transactionId, String rowId) {
        LogMinerEventRow row = getInsertLogMinerEventRow(scn, transactionId, Instant.now(), "TEST_TABLE", rowId, "'Undo'");
        Mockito.when(row.getEventType()).thenReturn(EventType.DELETE);
        Mockito.when(row.getOperation()).thenReturn("DELETE");
        Mockito.when(row.getRedoSql()).thenReturn("delete from \"DEBEZIUM\".\"TEST_TABLE\" where \"ID\" = '1';");
        Mockito.when(row.isRollbackFlag()).thenReturn(true);
        return row;
    }

    private LogMinerEventRow getUnsupportedLogMinerEventRow(long scn, String transactionId, String tableName) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.UNSUPPORTED);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getReplicationMarkerLogMinerEventRow(long scn, String transactionId) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.REPLICATION_MARKER);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private LogMinerEventRow getDdlLogMinerEventRow(long scn, String transactionId, String tableName, String sql) {
        LogMinerEventRow row = Mockito.mock(LogMinerEventRow.class);
        Mockito.when(row.getEventType()).thenReturn(EventType.DDL);
        Mockito.when(row.getTransactionId()).thenReturn(transactionId);
        Mockito.when(row.getScn()).thenReturn(Scn.valueOf(scn));
        Mockito.when(row.getChangeTime()).thenReturn(Instant.now());
        Mockito.when(row.getTableName()).thenReturn(tableName);
        Mockito.when(row.getTablespaceName()).thenReturn("DEBEZIUM");
        Mockito.when(row.getTableId()).thenReturn(TableId.parse("ORCLPDB1.DEBEZIUM." + tableName));
        Mockito.when(row.getRowId()).thenReturn("AAAAAAAAAAAAAAAAAA");
        Mockito.when(row.getRedoSql()).thenReturn(sql);
        Mockito.when(row.getThread()).thenReturn(1);
        return row;
    }

    private Object[] getNewColumnValues(LogMinerChangeRecordEmitter emitter) {
        try {
            final var field = io.debezium.connector.oracle.BaseChangeRecordEmitter.class.getDeclaredField("newColumnValues");
            field.setAccessible(true);
            return (Object[]) field.get(emitter);
        }
        catch (ReflectiveOperationException e) {
            throw new AssertionError("Unable to read emitted payload values", e);
        }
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

    protected BufferedStreamingChangeEventSource getChangeEventSource(Configuration config) throws Exception {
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

        source.setCurrentRedoThreadState(buildRedoThreadState(1, "PUBLIC"));

        return source;
    }

    // Helper class that permits exposing some protected methods for mocking
    protected static class BufferedStreamingChangeEventSource extends BufferedLogMinerStreamingChangeEventSource {

        private final ChangeEventSourceContext context;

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
        }

        @Override
        protected ChangeEventSourceContext getContext() {
            // Necessary for mock purposes only
            return context;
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
        public void handleTruncateEvent(LogMinerEventRow event) throws InterruptedException {
            super.handleTruncateEvent(event);
        }

        public void setCurrentRedoThreadState(RedoThreadState state) throws Exception {
            var field = AbstractLogMinerStreamingChangeEventSource.class.getDeclaredField("currentRedoThreadState");
            field.setAccessible(true);
            field.set(this, state);
        }

        public int getDeferredTransactionCount() {
            return getDeferredTransactionsForTest().size();
        }

        public boolean hasDeferredTransaction(String transactionId) {
            return getDeferredTransactionsForTest().containsKey(transactionId);
        }

        public Scn getOldestDeferredTransactionStartScn() {
            try {
                final var method = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredMethod("getOldestDeferredTransactionStartScn");
                method.setAccessible(true);
                return (Scn) method.invoke(this);
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unable to invoke getOldestDeferredTransactionStartScn", e);
            }
        }

        public void cleanupDeferredTransactionsForTest(Duration retention) {
            try {
                final var method = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredMethod("cleanupDeferredTransactions", Duration.class);
                method.setAccessible(true);
                method.invoke(this, retention);
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unable to invoke deferred transaction cleanup", e);
            }
        }

        public void setCurrentSessionStartScnForTest(Scn scn) throws Exception {
            var ctxField = AbstractLogMinerStreamingChangeEventSource.class.getDeclaredField("sessionContext");
            ctxField.setAccessible(true);
            var ctx = ctxField.get(this);
            var scnField = ctx.getClass().getDeclaredField("currentSessionStartScn");
            scnField.setAccessible(true);
            scnField.set(ctx, scn);
        }

        @SuppressWarnings("unchecked")
        public boolean isHealingPendingForTest() throws Exception {
            var field = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("unhealedTransactions");
            field.setAccessible(true);
            return !((Map<String, Scn>) field.get(this)).isEmpty();
        }

        public Scn getHealingStartScnForTest() throws Exception {
            var method = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredMethod("getPendingHealingStartScn");
            method.setAccessible(true);
            return (Scn) method.invoke(this);
        }

        @SuppressWarnings("unchecked")
        public void prepareHealingPassForTest(Scn fromScn) throws Exception {
            var resetMethod = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredMethod("resetCachedTransactionsForHealing", Scn.class);
            resetMethod.setAccessible(true);
            resetMethod.invoke(this, fromScn);

            var inProgressField = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("healingPassInProgress");
            inProgressField.setAccessible(true);
            inProgressField.setBoolean(this, true);

            var unhealedField = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("unhealedTransactions");
            unhealedField.setAccessible(true);
            ((Map<String, Scn>) unhealedField.get(this)).clear();
        }

        public boolean shouldAbortCurrentBatchForTest() {
            return shouldAbortCurrentBatch();
        }

        public void pruneDeferredProcessedTransactionsForTest(Scn minCacheScn) {
            try {
                final var method = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredMethod(
                        "pruneDeferredProcessedTransactions", Scn.class, Scn.class, Scn.class);
                method.setAccessible(true);
                method.invoke(this, minCacheScn, Scn.NULL, Scn.NULL);
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unable to invoke deferred processed transaction pruning", e);
            }
        }

        @SuppressWarnings("unchecked")
        public int getDeferredProcessedTransactionCount() {
            try {
                final var field = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("deferredProcessedTransactions");
                field.setAccessible(true);
                return ((Map<String, Scn>) field.get(this)).size();
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unable to read deferred processed transaction state", e);
            }
        }

        public int getBufferedEventCount(String transactionId) {
            final Transaction transaction = getTransactionCache().getTransaction(transactionId);
            if (transaction == null) {
                return 0;
            }
            return getTransactionCache().getTransactionEventCount(transaction);
        }

        @SuppressWarnings("unchecked")
        private Map<String, ?> getDeferredTransactionsForTest() {
            try {
                final var field = BufferedLogMinerStreamingChangeEventSource.class.getDeclaredField("deferredTransactions");
                field.setAccessible(true);
                return (Map<String, ?>) field.get(this);
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unable to read deferred transaction state", e);
            }
        }
    }
}
