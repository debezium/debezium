/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.Serializable;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogEventMetadataProvider;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.connector.mysql.gtid.MySqlGtidSet;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.connector.mysql.jdbc.MySqlConnectionConfiguration;
import io.debezium.connector.mysql.jdbc.MySqlTextProtocolFieldReader;
import io.debezium.connector.mysql.jdbc.MySqlValueConverters;
import io.debezium.doc.FixFor;
import io.debezium.heartbeat.Heartbeat.ScheduledHeartbeat;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.pipeline.source.spi.DataChangeEventListener;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.MemorySchemaHistory;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;

class MySqlStreamingChangeEventSourceTest {

    private static final String SERVER_UUID = "24bc7850-2c16-11e6-a073-0242ac110002";

    private static final String FILENAME = "mysql-bin.000001";
    // Positions above 4 GiB model the full positions reported by the client from
    // debezium/mysql-binlog-connector-java#56. The pinned 0.42.0 client reports only the low 32 bits.
    private static final long BEGIN_POSITION = (1L << 32) + 120;
    private final List<Map<String, ?>> heartbeatOffsets = new ArrayList<>();
    private ReconnectingClient client;
    private MySqlStreamingChangeEventSourceMetrics metrics;
    private MySqlConnectorConfig connectorConfig;
    private MySqlTaskContext taskContext;
    private OfflineConnection connection;
    private MySqlDatabaseSchema schema;
    private ChangeEventQueue<DataChangeEvent> queue;
    private EventDispatcher<MySqlPartition, TableId> dispatcher;
    private final BinlogEventMetadataProvider metadataProvider = new BinlogEventMetadataProvider();

    @BeforeEach
    void setUp() {
        final var configuration = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "server")
                .with(BinlogConnectorConfig.HOSTNAME, "localhost")
                .with(BinlogConnectorConfig.PORT, 3306)
                .with(BinlogConnectorConfig.USER, "user")
                .with(BinlogConnectorConfig.SERVER_ID, 1)
                .with(BinlogConnectorConfig.KEEP_ALIVE, false)
                .with(MySqlConnectorConfig.SSL_MODE, "disabled")
                .with(MySqlConnectorConfig.READ_ONLY_CONNECTION, true)
                .with(MySqlConnectorConfig.SCHEMA_HISTORY, MemorySchemaHistory.class)
                .build();
        connectorConfig = new MySqlConnectorConfig(configuration);
        taskContext = new MySqlTaskContext(configuration, connectorConfig);
        final var schemaNameAdjuster = SchemaNameAdjuster.create();
        final TopicNamingStrategy<TableId> topicNamingStrategy = connectorConfig.getTopicNamingStrategy(MySqlConnectorConfig.TOPIC_NAMING_STRATEGY);
        final var valueConverters = new MySqlValueConverters(connectorConfig.getDecimalMode(), connectorConfig.getTemporalPrecisionMode(),
                connectorConfig.getBigIntUnsignedHandlingMode().asBigIntUnsignedMode(), connectorConfig.binaryHandlingMode(),
                MySqlValueConverters::adjustTemporal, connectorConfig.getEventConvertingFailureHandlingMode(),
                connectorConfig.getServiceRegistry(), connectorConfig.getUnavailableValuePlaceholder());

        connection = new OfflineConnection(connectorConfig);
        schema = new MySqlDatabaseSchema(connectorConfig, valueConverters, topicNamingStrategy, schemaNameAdjuster,
                false, new CustomConverterRegistry(List.of()), taskContext);
        queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(Duration.ofMillis(10))
                .loggingContextSupplier(() -> taskContext.configureLoggingContext("streaming"))
                .maxBatchSize(10)
                .maxQueueSize(20)
                .build();
        final var heartbeat = new ScheduledHeartbeat() {
            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            public void emitWithDelay(Map<String, ?> partition, OffsetContext offsetContext) {
                heartbeatOffsets.add(offsetContext.getOffset());
            }
        };
        dispatcher = new EventDispatcher<>(connectorConfig, topicNamingStrategy,
                schema, queue, tableId -> true, DataChangeEvent::new, metadataProvider, heartbeat, schemaNameAdjuster,
                new DebeziumHeaderProducer(taskContext));
    }

    @AfterEach
    void tearDown() throws Exception {
        try (var testConnection = connection) {
            schema.close();
        }
        finally {
            connectorConfig.getServiceRegistry().close();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "HEARTBEAT,    4294967496, IDLE",
            "HEARTBEAT_V2, 8589934592, IDLE",
            "HEARTBEAT_V2,          0, IDLE",
            "HEARTBEAT_V2, 8589934592, IN_TRANSACTION",
            "HEARTBEAT_V2, 8589934592, RESTORING"
    })
    @FixFor("debezium/dbz#2508")
    @SuppressWarnings("unchecked")
    void shouldDispatchServerHeartbeatsWithoutCountingThemAsBinlogEvents(EventType eventType, long heartbeatPosition, TransactionState state) throws Exception {
        final var offset = MySqlOffsetContext.initial(connectorConfig);
        offset.setBinlogStartPoint(FILENAME, BEGIN_POSITION);
        if (state == TransactionState.RESTORING) {
            offset.setInitialSkips(1, 2);
        }
        final Event heartbeat = event(eventType, heartbeatPosition, 40, null);
        offset.startGtid(SERVER_UUID + ":10", SERVER_UUID + ":1-10");
        final var snapshotContext = (MySqlReadOnlyIncrementalSnapshotContext<TableId>) offset.getIncrementalSnapshotContext();
        snapshotContext.addDataCollectionNamesToSnapshot("test", List.of("inventory.products"), List.of(), "");
        assertThat(snapshotContext.snapshotRunning()).isTrue();
        snapshotContext.setLowWatermark(new MySqlGtidSet(SERVER_UUID + ":1-5"));
        snapshotContext.setHighWatermark(new MySqlGtidSet(SERVER_UUID + ":1-10"));
        assertThat(snapshotContext.reachedHighWatermark(SERVER_UUID + ":10")).isTrue();
        final var incrementalSource = new ReadOnlySnapshotSource(connectorConfig, connection, dispatcher, schema, offset);
        dispatcher.setIncrementalSnapshotChangeEventSource(Optional.of(incrementalSource));
        final var metrics = stream(offset, List.of(heartbeat, heartbeat), () -> {
            if (state == TransactionState.IN_TRANSACTION) {
                offset.startNextTransaction();
                offset.completeEvent();
                offset.setRowNumber(1, 3);
            }
        });

        assertThat(incrementalSource.chunksRead).isEqualTo(1);
        assertThat(snapshotContext.reachedHighWatermark(SERVER_UUID + ":10")).isFalse();
        assertThat(metrics.getMilliSecondsBehindSource()).isZero();
        final long sourcePosition = heartbeatPosition > 0 ? heartbeatPosition : BEGIN_POSITION;
        assertThat(offset.getSource().binlogPosition()).isEqualTo(sourcePosition);
        assertThat(heartbeatOffsets).hasSize(2).allSatisfy(emitted -> {
            if (state == TransactionState.IDLE) {
                assertThat(emitted.get("pos")).isEqualTo(sourcePosition);
                assertThat(emitted).doesNotContainKeys("event", "row");
            }
            else {
                assertThat(emitted.get("pos")).isEqualTo(BEGIN_POSITION);
                assertThat(emitted.get("event")).isEqualTo(1L);
                assertThat(emitted.get("row")).isEqualTo(2L);
            }
        });
        assertThat(offset.eventsToSkipUponRestart()).isEqualTo(state == TransactionState.IDLE ? 0 : 1);
    }

    private static Stream<Arguments> replayCheckpoints() {
        return Stream.of(
                Arguments.of(2, 2, List.of(3003, 4001), 2L, 3L),
                Arguments.of(2, 0, List.of(3001, 3002, 3003, 4001), 2L, 1L),
                Arguments.of(0, 2, List.of(3003, 4001), 2L, 3L),
                Arguments.of(2, 3, List.of(4001), 3L, 1L),
                Arguments.of(3, 0, List.of(4001), 3L, 1L));
    }

    @ParameterizedTest
    @MethodSource("replayCheckpoints")
    @FixFor("debezium/dbz#2508")
    void shouldPreserveRestartPositionWhenInterruptedDuringReplay(int eventSkip, int rowSkip, List<Integer> expectedIds,
                                                                  long expectedFirstEvent, long expectedFirstRow)
            throws Exception {
        final Map<String, Object> saved = new HashMap<>(Map.of("file", FILENAME, "pos", BEGIN_POSITION, "gtids", SERVER_UUID + ":1-10"));
        if (eventSkip != 0) {
            saved.put("event", (long) eventSkip);
        }
        if (rowSkip != 0) {
            saved.put("row", (long) rowSkip);
        }
        final var loader = new MySqlOffsetContext.Loader(connectorConfig);
        final var rotate = new RotateEventData();
        rotate.setBinlogFilename(FILENAME);
        rotate.setBinlogPosition(4);
        // A GTID resume sends file metadata and a heartbeat for excluded transactions before the first BEGIN.
        final List<Event> preamble = List.of(event(EventType.ROTATE, 0, 47, rotate), event(EventType.FORMAT_DESCRIPTION, 127, 123, null),
                event(EventType.PREVIOUS_GTIDS, 198, 71, null), event(EventType.HEARTBEAT_V2, 1L << 32, 53, null));
        stream(loader.load(saved), preamble, () -> {
        });
        final Map<String, ?> checkpoint = heartbeatOffsets.get(heartbeatOffsets.size() - 1);

        final var tableId = new TableId("inventory", null, "products");
        final var id = Column.editor().name("id").position(1).jdbcType(Types.INTEGER).type("INT").optional(false).create();
        schema.refresh(Table.editor().tableId(tableId).addColumn(id).setPrimaryKeyNames("id").create());
        final var gtid = new GtidEventData();
        gtid.setGtid(SERVER_UUID + ":11");
        final var begin = new QueryEventData();
        begin.setSql("BEGIN");
        final var tableMap = new TableMapEventData();
        tableMap.setTableId(2);
        tableMap.setTable(tableId.table());
        tableMap.setDatabase(tableId.catalog());
        final List<Event> replay = new ArrayList<>(preamble);
        replay.add(event(EventType.GTID, BEGIN_POSITION, 120, gtid));
        replay.add(event(EventType.QUERY, BEGIN_POSITION + 35, 35, begin));
        replay.add(event(EventType.TABLE_MAP, BEGIN_POSITION + 75, 40, tableMap));
        replay.add(rows(BEGIN_POSITION + 125, 3001, 3002, 3003));
        replay.add(rows(BEGIN_POSITION + 175, 4001));
        final var nextFile = new RotateEventData();
        nextFile.setBinlogFilename("mysql-bin.000002");
        nextFile.setBinlogPosition(4);
        replay.add(event(EventType.XID, BEGIN_POSITION + 206, 31, null));
        replay.add(event(EventType.ROTATE, BEGIN_POSITION + 253, 47, nextFile));
        stream(loader.load(checkpoint), replay, () -> {
        });

        final var records = queue.poll().stream().map(DataChangeEvent::getRecord).toList();
        assertThat(records).extracting(record -> ((Struct) record.key()).getInt32("id")).containsExactlyElementsOf(expectedIds);
        assertThat(new HashMap<String, Object>(checkpoint)).containsAllEntriesOf(saved);
        final var first = records.get(0).sourceOffset();
        assertThat(first.get("pos")).isEqualTo(BEGIN_POSITION);
        assertThat(first.get("event")).isEqualTo(expectedFirstEvent);
        assertThat(first.get("row")).isEqualTo(expectedFirstRow);
        final var last = records.get(records.size() - 1).sourceOffset();
        assertThat(last.get("pos")).isEqualTo(BEGIN_POSITION);
        assertThat(last.get("event")).isEqualTo(3L);
        assertThat(last.get("row")).isEqualTo(1L);
        final var afterCommitAndRotate = heartbeatOffsets.get(heartbeatOffsets.size() - 1);
        assertThat(afterCommitAndRotate.get("file")).isEqualTo(nextFile.getBinlogFilename());
        assertThat(afterCommitAndRotate.get("pos")).isEqualTo(4L);
        assertThat(afterCommitAndRotate).doesNotContainKeys("event", "row");
    }

    @ParameterizedTest
    @CsvSource({ "1, false", "2, false", "3, false", "4, false", "5, false", "1, true", "2, true", "3, true", "4, true", "5, true" })
    @FixFor("debezium/dbz#3383")
    void shouldSendEachRowOnceWhenATransactionDoesNotFitIntoTheBuffer(int bufferSize, boolean gtids) throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT", "12: BEGIN 4 COMMIT");
        final var rowsWithLargeBuffer = rows(stream(6, gtids, server));

        assertThat(rows(stream(bufferSize, gtids, server))).hasSize(4).isEqualTo(rowsWithLargeBuffer);
        // The client goes back to BEGIN. With GTIDs it asks for no position, because the server finds the transaction itself
        assertThat(client.connections.get(1)).isEqualTo(gtids ? "/4" : FILENAME + "/" + (BEGIN_POSITION + 50));
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3, 4, 5 })
    @FixFor("debezium/dbz#3383")
    void shouldSendTheFirstTransactionBeforeItsEndWhenTheClientHasNoGtidYet(int bufferSize) throws Exception {
        final Map<String, ?> noOffset = Map.of("file", "", "pos", 0L);
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT", "12: BEGIN 4 ROLLBACK");
        final var rowsWithLargeBuffer = rows(stream(6, true, noOffset, server));

        assertThat(rows(stream(bufferSize, true, noOffset, server))).hasSize(3).isEqualTo(rowsWithLargeBuffer);
        assertThat(client.connections).hasSize(1);
        assertThat(metrics.getNumberOfLargeTransactions()).isEqualTo(bufferSize < 3 ? 2 : 1);
        assertThat(metrics.getNumberOfCommittedTransactions()).isEqualTo(1);
        assertThat(metrics.getNumberOfNotWellFormedTransactions()).isZero();
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldDropTheFirstTransactionWhenItFitsIntoTheBufferAndIsRolledBack() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 ROLLBACK", "12: BEGIN 4 COMMIT");

        // The events up to row 3 fill the buffer, and ROLLBACK needs no space
        assertThat(ids(stream(5, true, Map.of("file", "", "pos", 0L), server))).containsExactly(4);
    }

    /** Only with GTIDs. Without them the client goes on behind the transaction, as long as debezium/dbz#2914 is open. */
    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2, 3, 4, 5, 6, 7, 8 })
    @FixFor("debezium/dbz#3383")
    void shouldLoseNoRowWhenTheConnectionBreaksWhileATransactionIsReadAgain(int breakAfter) throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT", "12: BEGIN 4 COMMIT");

        // Rows from before the break come twice, as without a buffer
        assertThat(ids(stream(3, true, server, server.breakAfter(breakAfter), server))).endsWith(1, 2, 3, 4);
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldSendEachRowOnceWhenTheEventsHaveNoPosition() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT", "12: BEGIN 4 COMMIT");
        // As MariaDB does with the binlog in InnoDB
        server.binlog.forEach(event -> event.<EventHeaderV4> getHeader().setNextPosition(0));

        assertThat(ids(stream(3, true, server))).containsExactly(1, 2, 3, 4);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @FixFor("debezium/dbz#3383")
    void shouldBufferATransactionAgainWhenTheConnectionBreaksBeforeItsEnd(boolean gtids) throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 ROLLBACK", "12: BEGIN 4 COMMIT");

        // The buffer is full when the connection breaks, behind row 2
        assertThat(ids(stream(3, gtids, server.breakAfter(7), server))).containsExactly(4);
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldBufferATransactionAgainEachTimeTheConnectionBreaks() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 ROLLBACK", "12: BEGIN 4 COMMIT");

        // It breaks two times behind row 3, when the buffer is full
        assertThat(ids(stream(4, true, server.breakAfter(8), server, server.breakAfter(8), server))).containsExactly(4);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @FixFor("debezium/dbz#3383")
    void shouldSendEachRowOnceWhenATransactionHasNoCommitEvent(boolean positions) throws Exception {
        // As a prepared XA transaction on MariaDB. The buffer sees its end only when the next one begins
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 4 PREPARE", "12: BEGIN 5 COMMIT");
        if (!positions) {
            server.binlog.forEach(event -> event.<EventHeaderV4> getHeader().setNextPosition(0));
        }

        assertThat(ids(stream(4, true, server))).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldSendNothingAgainBehindATransactionWithoutCommitEvent() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 4 PREPARE", "12: BEGIN 5 COMMIT", "13: BEGIN 6 COMMIT", "14: BEGIN 7 8 9 COMMIT");

        // For the last one the client goes back to its BEGIN, and not to the one of transaction 12
        assertThat(ids(stream(4, false, server))).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9);
        // Transaction 13 fills the buffer exactly, so the BEGIN of transaction 12 must be gone
        assertThat(metrics.getNumberOfLargeTransactions()).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldNotDropTheBeginOfATransactionWithoutCommitEvent() throws Exception {
        // As prepared XA transactions on MariaDB. The second one of two goes past the buffer, but its BEGIN waits there
        final var server = new Server(FILENAME, "11: BEGIN 1 PREPARE", "12: BEGIN 2 PREPARE", "13: BEGIN 3 4 COMMIT",
                "14: BEGIN 5 PREPARE", "15: BEGIN 6 PREPARE", "16: BEGIN 7 8 9 COMMIT");
        stream(0, true, server);
        final int events = heartbeatOffsets.size();
        heartbeatOffsets.clear();

        assertThat(ids(stream(5, true, server))).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9);
        // Each event goes out. Only transaction 16 does not fit, so three come twice: ROTATE, FORMAT_DESCRIPTION, and the GTID event of transaction 16
        assertThat(heartbeatOffsets).hasSize(events + 3);

        // The last seven offsets come with row 7 and behind it. A restart from each one before them must bring all three rows
        final var offsets = List.copyOf(heartbeatOffsets);
        for (Map<String, ?> restart : offsets.subList(0, offsets.size() - 7)) {
            assertThat(ids(stream(5, true, restart, server))).endsWith(7, 8, 9);
        }
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldReadATransactionAgainFromAnotherServer() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT");
        // This server has the transaction at another place, behind two that the first server did not have
        final var otherServer = new Server("mysql-bin.000007", "20: BEGIN 5 COMMIT", "21: BEGIN 6 COMMIT", "11: BEGIN 1 2 3 COMMIT", "12: BEGIN 4 ROLLBACK");

        final var records = stream(4, true, server, otherServer);

        assertThat(ids(records)).containsExactly(5, 6, 1, 2, 3);
        // Until the end of transaction 11, a restart must still ask for it
        assertThat(gtids(records)).containsExactly(":1-10", ":1-10:20-20", ":1-10:20-21", ":1-10:20-21", ":1-10:20-21");
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldGoOnWhenAnotherTransactionIsRolledBackInTheSecondRead() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 3 COMMIT");
        // The first server did not have transaction 20. Without a buffer, a ROLLBACK stops the connector
        final var otherServer = new Server("mysql-bin.000007", "20: BEGIN 5 ROLLBACK", "11: BEGIN 1 2 3 COMMIT");

        assertThat(ids(stream(4, true, server, otherServer))).endsWith(1, 2, 3);
        assertThat(metrics.getNumberOfNotWellFormedTransactions()).isZero();
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldKeepTheGtidOfATransactionThatIsRolledBack() throws Exception {
        // As on MariaDB, the GTID event of transaction 12 is inside the transaction, so the buffer drops it
        final var server = new Server(FILENAME, "11: BEGIN 1 COMMIT", "BEGIN 12: 2 ROLLBACK", "13: BEGIN 3 COMMIT", "14: BEGIN 4 COMMIT");

        // A restart inside transaction 13 must not ask for transaction 12 again
        assertThat(gtids(stream(5, true, server))).containsExactly(":1-10", ":1-12", ":1-13");
    }

    @Test
    @FixFor("debezium/dbz#3383")
    void shouldStartTheRowCountAgainWhenATransactionIsRolledBackAfterARestart() throws Exception {
        final var server = new Server(FILENAME, "11: BEGIN 1 2 COMMIT");
        // With provide.transaction.metadata the offset of row 1 also has the row count of its transaction
        final var offset = new HashMap<String, Object>(stream(6, true, server).get(0).sourceOffset());
        offset.put("transaction_id", SERVER_UUID + ":11");
        offset.put("transaction_data_collection_order_inventory.products", 1L);
        // The other server has one more transaction, and it comes first
        final var otherServer = new Server("mysql-bin.000007", "20: BEGIN 5 ROLLBACK", "11: BEGIN 1 2 COMMIT");

        final var records = stream(6, true, offset, otherServer);

        // Row 1 comes again, so it must count as the first row again
        assertThat(ids(records)).containsExactly(1, 2);
        assertThat(records.get(0).sourceOffset()).doesNotContainKeys("transaction_id", "transaction_data_collection_order_inventory.products");
    }

    @ParameterizedTest
    @CsvSource({ "true, true", "false, true", "false, false" })
    @FixFor("debezium/dbz#3383")
    void shouldSkipNothingAfterARestartInsideATransactionThatIsRolledBack(boolean first, boolean positions) throws Exception {
        // Rows go out before the ROLLBACK comes, if the transaction is the very first one, or behind one without a commit event
        final var server = first ? new Server(FILENAME, "11: BEGIN 1 2 3 4 ROLLBACK", "12: BEGIN 5 6 7 8 COMMIT")
                : new Server(FILENAME, "11: BEGIN 1 2 3 4 PREPARE", "12: BEGIN 1 ROLLBACK", "13: BEGIN 5 6 7 8 COMMIT");
        if (!positions) {
            server.binlog.forEach(event -> event.<EventHeaderV4> getHeader().setNextPosition(0));
        }
        final Map<String, ?> offset = first ? Map.of("file", "", "pos", 0L) : Map.of("file", FILENAME, "pos", BEGIN_POSITION, "gtids", SERVER_UUID + ":1-10");
        assertThat(ids(stream(5, true, offset, server))).endsWith(5, 6, 7, 8);

        // The last nine offsets come with row 5 and behind it. A restart from each one before them must bring all four rows
        final var offsets = List.copyOf(heartbeatOffsets);
        for (Map<String, ?> restart : offsets.subList(0, offsets.size() - 9)) {
            assertThat(ids(stream(5, true, restart, server))).endsWith(5, 6, 7, 8);
        }
    }

    /** Streams with a buffer, and with or without GTIDs. */
    private List<SourceRecord> stream(int bufferSize, boolean gtids, Server... servers) throws Exception {
        final Map<String, Object> offset = new HashMap<>(Map.of("file", FILENAME, "pos", BEGIN_POSITION));
        if (gtids) {
            offset.put("gtids", SERVER_UUID + ":1-10");
        }
        return stream(bufferSize, gtids, offset, servers);
    }

    private List<SourceRecord> stream(int bufferSize, boolean gtids, Map<String, ?> offset, Server... servers) throws Exception {
        connectorConfig = new MySqlConnectorConfig(connectorConfig.getConfig().edit()
                .with(BinlogConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, bufferSize)
                .with(BinlogConnectorConfig.IGNORE_GTID_ON_RECOVERY, !gtids)
                .build());
        final var id = Column.editor().name("id").position(1).jdbcType(Types.INTEGER).type("INT").create();
        schema.refresh(Table.editor().tableId(new TableId("inventory", null, "products")).addColumn(id).setPrimaryKeyNames("id").create());
        final var context = new TestContext();
        client = new ReconnectingClient(context, servers);
        metrics = stream(new MySqlOffsetContext.Loader(connectorConfig).load(offset), context, client);
        metrics.unregister(); // ends the thread that they have started
        return queue.poll().stream().map(DataChangeEvent::getRecord).toList();
    }

    /** Each row with its source and its offset. */
    private static List<String> rows(List<SourceRecord> records) {
        return records.stream().map(record -> record.key() + " " + ((Struct) record.value()).getStruct("source") + " " + record.sourceOffset()).toList();
    }

    private static List<Integer> ids(List<SourceRecord> records) {
        return records.stream().map(record -> ((Struct) record.key()).getInt32("id")).toList();
    }

    /** The GTID set of each offset, without the id of the server. */
    private static List<String> gtids(List<SourceRecord> records) {
        return records.stream().map(record -> record.sourceOffset().get("gtids").toString().replace(SERVER_UUID, "")).toList();
    }

    /** Transactions such as "11: BEGIN 1 2 COMMIT", with a GTID, one TABLE_MAP event, and one event for each row. Each event has 50 bytes. */
    private static List<Event> binlog(String... transactions) {
        final List<Event> events = new ArrayList<>();
        for (String transaction : transactions) {
            for (String part : transaction.split(" ")) {
                final long nextPosition = BEGIN_POSITION + 50L * (events.size() + 1);
                if (part.endsWith(":")) {
                    final var gtid = new GtidEventData();
                    gtid.setGtid(SERVER_UUID + ":" + part.replace(":", ""));
                    events.add(event(EventType.GTID, nextPosition, 50, gtid));
                }
                else if (part.equals("COMMIT") || part.equals("PREPARE")) {
                    events.add(event(part.equals("COMMIT") ? EventType.XID : EventType.XA_PREPARE, nextPosition, 50, null));
                }
                else if (part.equals("BEGIN") || part.equals("ROLLBACK")) {
                    final var query = new QueryEventData();
                    query.setSql(part);
                    events.add(event(EventType.QUERY, nextPosition, 50, query));
                    if (part.equals("BEGIN")) {
                        final var tableMap = new TableMapEventData();
                        tableMap.setTableId(2);
                        tableMap.setDatabase("inventory");
                        tableMap.setTable("products");
                        events.add(event(EventType.TABLE_MAP, nextPosition + 50, 50, tableMap));
                    }
                }
                else {
                    events.add(rows(nextPosition, Integer.valueOf(part)));
                }
            }
        }
        return events;
    }

    private static Event rows(long nextPosition, Integer... ids) {
        final var rows = new WriteRowsEventData();
        rows.setTableId(2);
        final BitSet includedColumns = new BitSet();
        includedColumns.set(0);
        rows.setIncludedColumns(includedColumns);
        rows.setRows(Arrays.stream(ids).map(id -> new Serializable[]{ id }).toList());
        return event(EventType.WRITE_ROWS, nextPosition, 50, rows);
    }

    private static Event event(EventType type, long nextPosition, int length, EventData data) {
        final var header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(nextPosition != 0 && type != EventType.HEARTBEAT && type != EventType.HEARTBEAT_V2 ? 12000 : 0);
        header.setEventLength(length);
        header.setNextPosition(nextPosition);
        return new Event(header, data);
    }

    private MySqlStreamingChangeEventSourceMetrics stream(MySqlOffsetContext offset, List<Event> events, Runnable onConnect) throws Exception {
        final var context = new TestContext();
        final var client = new BinaryLogClient("localhost", 3306, "user", "") {
            @Override
            public void connect(long timeout) {
                try {
                    onConnect.run();
                    for (Event event : events) {
                        getEventListeners().forEach(listener -> listener.onEvent(event));
                    }
                }
                finally {
                    context.running = false;
                }
            }
        };
        return stream(offset, context, client);
    }

    private MySqlStreamingChangeEventSourceMetrics stream(MySqlOffsetContext offset, TestContext context, BinaryLogClient client) throws Exception {
        final var metrics = new MySqlStreamingChangeEventSourceMetrics(taskContext, queue, metadataProvider, schema::tableIds, client);
        metrics.setMilliSecondsBehindSource(123);
        final var errorHandler = new MySqlErrorHandler(connectorConfig, queue, null);
        final var source = new MySqlStreamingChangeEventSource(connectorConfig, connection, dispatcher, errorHandler, Clock.system(),
                taskContext, schema, metrics, null, client);
        source.init(offset);
        source.execute(context, new MySqlPartition("server", null), offset);
        assertThat(errorHandler.getProducerThrowable()).isNull();
        return metrics;
    }

    private enum TransactionState {
        IDLE,
        IN_TRANSACTION,
        RESTORING
    }

    private static class OfflineConnection extends MySqlConnection {
        private OfflineConnection(MySqlConnectorConfig connectorConfig) {
            super(new MySqlConnectionConfiguration(connectorConfig.getConfig()), new MySqlTextProtocolFieldReader(connectorConfig));
        }

        @Override
        public JdbcConnection query(String query, ResultSetConsumer consumer) {
            assertThat(query).isEqualTo(BINARY_LOG_STATUS_STATEMENT);
            return this;
        }

        @Override
        public boolean isGtidModeEnabled() {
            return true;
        }

        @Override
        public MySqlGtidSet knownGtidSet() {
            return new MySqlGtidSet(SERVER_UUID + ":1-10");
        }

        @Override
        public MySqlGtidSet purgedGtidSet() {
            return new MySqlGtidSet("");
        }

        @Override
        public boolean isBinlogRowImageNoblob() {
            return false;
        }
    }

    /** The binlog of a server. The connection breaks after this number of events. */
    private record Server(String filename, List<Event> binlog, int events) {
        private Server(String filename, String... transactions) {
            this(filename, MySqlStreamingChangeEventSourceTest.binlog(transactions), Integer.MAX_VALUE);
        }

        private Server breakAfter(int events) {
            return new Server(filename, binlog, events);
        }
    }

    /** Connects to one server after the other, and to the last one again and again. Keeps its position and its GTID set as the real client does. */
    private static class ReconnectingClient extends BinaryLogClient {
        private final TestContext context;
        private final List<Server> servers;
        private final List<String> connections = new ArrayList<>();
        private int connectionChanges;
        private long transactionPosition;
        private boolean reading;
        private boolean broken;

        private ReconnectingClient(TestContext context, Server... servers) {
            super("localhost", 3306, "user", "");
            this.context = context;
            this.servers = List.of(servers);
        }

        @Override
        public void setGtidSet(String gtidSet) {
            super.setGtidSet(gtidSet);
            if (this.gtidSet == null) {
                this.gtidSet = new GtidSet(""); // the real client does this when it connects
            }
        }

        @Override
        public long getConnectionId() {
            return connections.size();
        }

        @Override
        public void connect(long timeout) {
            connect();
        }

        @Override
        public void connect() {
            final boolean calledFromListener = reading;
            reading = true;
            do {
                broken = false;
                read(servers.get(Math.min(connections.size(), servers.size() - 1)));
                // The keepalive thread connects again, but only when the listener has returned
            } while (broken && !calledFromListener);
            reading = calledFromListener;
        }

        private void read(Server server) {
            connections.add(getBinlogFilename() + "/" + getBinlogPosition());
            assertThat(connections).hasSizeLessThan(6);
            final int current = ++connectionChanges;
            gtid = null;

            int sent = 0;
            for (Event event : events(server)) {
                if (sent++ == server.events) {
                    // Without GTIDs the keepalive thread goes back to the start of the open transaction
                    if (gtidSet == null && transactionPosition != 0) {
                        setBinlogPosition(transactionPosition);
                    }
                    broken = true;
                    return;
                }
                final EventHeaderV4 header = event.getHeader();
                if (header.getEventType() == EventType.QUERY || header.getEventType() == EventType.XID) {
                    transactionPosition = header.getEventType() == EventType.XID ? 0 : getBinlogPosition();
                }
                updateGtidSet(event);
                if (header.getEventType() == EventType.XA_PREPARE) {
                    // On MariaDB the real client counts the GTID before this event, at XA END
                    commitGtid("COMMIT");
                }
                getEventListeners().forEach(listener -> listener.onEvent(event));
                if (event.getData() instanceof RotateEventData rotate) {
                    setBinlogFilename(rotate.getBinlogFilename());
                    setBinlogPosition(rotate.getBinlogPosition());
                }
                else if (header.getNextPosition() > 0 && header.getEventType() != EventType.TABLE_MAP) {
                    setBinlogPosition(header.getNextPosition());
                }
                if (current != connectionChanges) {
                    return; // the buffer has disconnected the client to read a transaction again
                }
            }
            context.running = false;
        }

        /** ROTATE, FORMAT_DESCRIPTION, and then the transactions that are not in the GTID set, or without GTIDs everything from the position on. */
        private List<Event> events(Server server) {
            final var rotate = new RotateEventData();
            rotate.setBinlogFilename(server.filename);
            rotate.setBinlogPosition(gtidSet == null ? getBinlogPosition() : 4);
            final List<Event> events = new ArrayList<>(List.of(event(EventType.ROTATE, 0, 47, rotate), event(EventType.FORMAT_DESCRIPTION, 0, 123, null)));
            events.get(1).<EventHeaderV4> getHeader().setTimestamp(12000);
            boolean wanted = false;
            for (Event event : server.binlog) {
                if (event.getData() instanceof GtidEventData data) {
                    wanted = gtidSet != null && !new GtidSet(data.getMySqlGtid().toString()).isContainedWithin(gtidSet);
                }
                if (wanted || gtidSet == null && event.<EventHeaderV4> getHeader().getPosition() >= getBinlogPosition()) {
                    events.add(event);
                }
            }
            return events;
        }

        @Override
        public void disconnect() {
            ++connectionChanges;
        }
    }

    private static class ReadOnlySnapshotSource extends MySqlReadOnlyIncrementalSnapshotChangeEventSource {
        private int chunksRead;

        @SuppressWarnings("unchecked")
        private ReadOnlySnapshotSource(MySqlConnectorConfig config, MySqlConnection connection,
                                       EventDispatcher<MySqlPartition, TableId> dispatcher, MySqlDatabaseSchema schema,
                                       MySqlOffsetContext offset) {
            super(config, connection, dispatcher, schema, Clock.system(), SnapshotProgressListener.NO_OP(), DataChangeEventListener.NO_OP(), null);
            setContext((IncrementalSnapshotContext<TableId>) offset.getIncrementalSnapshotContext());
        }

        @Override
        protected void readChunk(MySqlPartition partition, OffsetContext offsetContext) {
            ++chunksRead;
        }
    }

    private static class TestContext implements ChangeEventSourceContext {
        private boolean running = true;

        @Override
        public boolean isPaused() {
            return false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public void resumeStreaming() {
        }

        @Override
        public void waitSnapshotCompletion() {
        }

        @Override
        public void streamingPaused() {
        }

        @Override
        public void waitStreamingPaused() {
        }
    }
}
