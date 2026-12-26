/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_ARCHIVE_LOG_ONLY_MODE;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS;
import static io.debezium.connector.oracle.OracleConnectorConfig.LOG_MINING_BUFFER_TYPE;
import static io.debezium.connector.oracle.OracleConnectorConfig.SIGNAL_DATA_COLLECTION;
import static io.debezium.connector.oracle.OracleConnectorConfig.validateEhCacheGlobalConfigField;
import static io.debezium.connector.oracle.OracleConnectorConfig.validateEhcacheConfigFieldRequired;
import static io.debezium.connector.oracle.OracleConnectorConfig.validateLogMiningInfinispanCacheConfiguration;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.storage.kafka.history.KafkaSchemaHistory;

public class OracleConnectorConfigTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(OracleConnectorConfigTest.class);

    @Test
    void droppedTableRecoveryIsDisabledByDefault() {
        final Configuration.Builder builder = Configuration.create()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(OracleConnectorConfig.HOSTNAME, "MyHostname")
                .with(OracleConnectorConfig.DATABASE_NAME, "mydb");

        assertThat(new OracleConnectorConfig(builder.build()).isLogMiningDroppedTableRecovery()).isFalse();
        assertThat(new OracleConnectorConfig(builder.with(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY, true).build())
                .isLogMiningDroppedTableRecovery()).isTrue();
        assertThat(OracleConnectorConfig.LOG_MINING_DROPPED_TABLE_RECOVERY.defaultValue()).isEqualTo(false);
    }

    @Test
    void validXtreamNoUrl() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.HOSTNAME, "MyHostname")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.XSTREAM_SERVER_NAME, "myserver")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertTrue(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    void validLogminerNoUrl() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.HOSTNAME, "MyHostname")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertTrue(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    void validXtreamWithUrl() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.URL, "jdbc:oci:thin:@myserver/mydatabase")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.XSTREAM_SERVER_NAME, "myserver")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertTrue(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    void validLogminerWithUrl() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.URL, "MyHostname")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertTrue(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    void validUrlTNS() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.URL,
                                "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=192.68.1.11)(PORT=1701))(ADDRESS=(PROTOCOL=TCP)(HOST=192.68.1.12)(PORT=1701))(ADDRESS=(PROTOCOL=TCP)(HOST=192.68.1.13)(PORT=1701))(LOAD_BALANCE = yes)(FAILOVER = on)(CONNECT_DATA =(SERVER = DEDICATED)(SERVICE_NAME = myserver.mydomain.com)(FAILOVER_MODE =(TYPE = SELECT)(METHOD = BASIC)(RETRIES = 3)(DELAY = 5))))")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertTrue(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    void invalidNoHostnameNoUri() throws Exception {

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.DATABASE_NAME, "mydb")
                        .with(OracleConnectorConfig.USER, "debezium")
                        .with(KafkaSchemaHistory.BOOTSTRAP_SERVERS, "localhost:9092")
                        .with(KafkaSchemaHistory.TOPIC, "history")
                        .build());
        assertFalse(connectorConfig.validateAndRecord(OracleConnectorConfig.ALL_FIELDS, LOGGER::error));
    }

    @Test
    @FixFor("DBZ-5146")
    public void validQueryFetchSizeDefaults() throws Exception {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .build());
        assertEquals(connectorConfig.getQueryFetchSize(), 10_000);
    }

    @Test
    @FixFor("DBZ-5146")
    public void validQueryFetchSizeAvailable() throws Exception {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(
                Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                        .with(OracleConnectorConfig.QUERY_FETCH_SIZE, 15_000)
                        .build());
        assertEquals(connectorConfig.getQueryFetchSize(), 15_000);
    }

    @Test
    @FixFor("DBZ-2754")
    public void validTransactionRetentionDefaults() throws Exception {
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningTransactionRetention()).isEqualTo(Duration.ZERO);
    }

    @Test
    @FixFor("DBZ-2754")
    public void testTransactionRetention() throws Exception {
        final Field transactionRetentionField = OracleConnectorConfig.LOG_MINING_TRANSACTION_RETENTION_MS;

        Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(transactionRetentionField, 10_800_000)
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isTrue();

        OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningTransactionRetention()).isEqualTo(Duration.ofHours(3));

        config = Configuration.create().with(transactionRetentionField, 0).build();
        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isTrue();

        config = Configuration.create().with(transactionRetentionField, -1).build();
        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("DBZ-6355")
    public void testTransactionRetentionMs() throws Exception {
        final Field transactionRetentionField = OracleConnectorConfig.LOG_MINING_TRANSACTION_RETENTION_MS;

        Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(transactionRetentionField, 10800000L)
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isTrue();

        OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningTransactionRetention()).isEqualTo(Duration.ofHours(3));

        config = Configuration.create().with(transactionRetentionField, 0).build();
        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isTrue();

        config = Configuration.create().with(transactionRetentionField, -1).build();
        assertThat(config.validateAndRecord(Collections.singletonList(transactionRetentionField), LOGGER::error)).isFalse();

        config = Configuration.create().with(transactionRetentionField, 900000L).build();
        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningTransactionRetention()).isEqualTo(Duration.ofMinutes(15));
    }

    @Test
    @FixFor({ "DBZ-3557", "debezium/dbz#2787" })
    public void testSnapshotLockMode() throws Exception {
        final Field snapshotLockMode = OracleConnectorConfig.SNAPSHOT_LOCKING_MODE;

        Configuration config = Configuration.create().with(snapshotLockMode, "shared")
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .build();
        assertThat(config.validateAndRecord(Collections.singletonList(snapshotLockMode), LOGGER::error)).isTrue();

        OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getSnapshotLockingMode().get().usesLocking()).isTrue();

        config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(snapshotLockMode, "none")
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(snapshotLockMode), LOGGER::error)).isTrue();

        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getSnapshotLockingMode().get().usesLocking()).isFalse();

        config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(snapshotLockMode, "extended")
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(snapshotLockMode), LOGGER::error)).isTrue();

        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getSnapshotLockingMode().get()).isEqualTo(OracleConnectorConfig.SnapshotLockingMode.EXTENDED);
        assertThat(connectorConfig.getSnapshotLockingMode().get().usesLocking()).isTrue();
    }

    @Test
    @FixFor("DBZ-3813")
    public void testDatabasePortAndRacNodeConfigurations() throws Exception {
        final Field racNodes = OracleConnectorConfig.RAC_NODES;
        final Field port = OracleConnectorConfig.PORT;

        // Test backward compatibility of rac.nodes using no port with database.port
        Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(port, "1521")
                .with(racNodes, "1.2.3.4,1.2.3.5")
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isTrue();

        OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getRacNodes()).hasSize(2);
        assertThat(connectorConfig.getRacNodes()).contains("1.2.3.4:1521", "1.2.3.5:1521");

        // Test rac.nodes using combination of with/without port with database.port
        config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(port, "1521")
                .with(racNodes, "1.2.3.4,1.2.3.5:1522")
                .build();
        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isTrue();

        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getRacNodes()).hasSize(2);
        assertThat(connectorConfig.getRacNodes()).contains("1.2.3.4:1521", "1.2.3.5:1522");

        // Test rac.nodes using different ports with no database.port
        config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(racNodes, "1.2.3.4:1523,1.2.3.5:1522")
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isTrue();

        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getRacNodes()).hasSize(2);
        assertThat(connectorConfig.getRacNodes()).contains("1.2.3.4:1523", "1.2.3.5:1522");

        // Test rac.nodes using different ports that differ from database.port
        config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(port, "1521")
                .with(racNodes, "1.2.3.4:1523,1.2.3.5:1522")
                .build();

        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isTrue();

        connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getRacNodes()).hasSize(2);
        assertThat(connectorConfig.getRacNodes()).contains("1.2.3.4:1523", "1.2.3.5:1522");

        // Test rac.nodes using no port with no database port
        config = Configuration.create().with(racNodes, "1.2.3.4,1.2.3.5").build();
        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isFalse();

        // Test rac.nodes using combination of with/without port and no database.port
        config = Configuration.create().with(racNodes, "1.2.3.4,1.2.3.5:1522").build();
        assertThat(config.validateAndRecord(Collections.singletonList(racNodes), LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("DBZ-2543")
    public void testOpenLogReplicatorConfigFailureWhenNotProvidingRequiredOptions() throws Exception {
        List<Field> fields = List.of(OracleConnectorConfig.OLR_SOURCE, OracleConnectorConfig.OLR_HOST, OracleConnectorConfig.OLR_PORT);
        Configuration config = Configuration.create().with(OracleConnectorConfig.CONNECTOR_ADAPTER, "olr").build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("DBZ-2543")
    public void testOpenLogReplicatorConfig() throws Exception {
        List<Field> fields = List.of(OracleConnectorConfig.OLR_SOURCE, OracleConnectorConfig.OLR_HOST, OracleConnectorConfig.OLR_PORT);
        Configuration config = Configuration.create()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "olr")
                .with(OracleConnectorConfig.OLR_SOURCE, "oracle")
                .with(OracleConnectorConfig.OLR_HOST, "localhost")
                .with(OracleConnectorConfig.OLR_PORT, "9000")
                .build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    @FixFor("DBZ-8886")
    public void shouldReturnDefaultValueForInvalidLogMiningBufferWhenValidateLogMiningInfinispanCache() {
        Configuration configuration = Configuration.create()
                .with(LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS.name(), "aValue")
                .with(LOG_MINING_BUFFER_TYPE.name(), "null")
                .build();

        Field.ValidationOutput unreachableState = (field, value, problemMessage) -> {
            throw new RuntimeException("unreachable state");
        };

        List<Integer> actual = Stream.of(
                () -> validateEhCacheGlobalConfigField(configuration, LOG_MINING_ARCHIVE_LOG_ONLY_MODE, unreachableState),
                () -> validateLogMiningInfinispanCacheConfiguration(configuration, LOG_MINING_ARCHIVE_LOG_ONLY_MODE, unreachableState),
                (Supplier<Integer>) () -> validateEhcacheConfigFieldRequired(configuration, LOG_MINING_ARCHIVE_LOG_ONLY_MODE, unreachableState))
                .map(Supplier::get)
                .toList();

        assertThat(actual).containsOnly(0);
    }

    @Test
    @FixFor("DBZ-8886")
    public void shouldReturnInvalidValueForLogMiningBufferWhenValidateLogMiningBufferType() {
        Configuration configuration = Configuration.create()
                .with(LOG_MINING_BUFFER_TYPE.name(), "null")
                .build();

        boolean actual = LOG_MINING_BUFFER_TYPE.validate(
                configuration,
                (field, value, problemMessage) -> assertThat(problemMessage).isEqualTo("Value must be one of ehcache, memory, infinispan_embedded, infinispan_remote"));

        assertThat(actual).isFalse();
    }

    @Test
    @FixFor("DBZ-8886")
    public void shouldReturnValidValueForLogMiningBufferWhenValidateLogMiningBufferType() {
        final Configuration configuration = Configuration.create()
                .with(LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS.name(), "A_CORRECT_VALUE")
                .with(LOG_MINING_BUFFER_TYPE.name(), "infinispan_embedded")
                .build();

        boolean actual = LOG_MINING_BUFFER_TYPE.validate(
                configuration,
                (field, value, problemMessage) -> {
                    throw new RuntimeException("unreachable state");
                });

        assertThat(actual).isTrue();
    }

    @Test
    @FixFor("DBZ-9001")
    public void shouldFailValidationDueToSignalDataCollectionNotFullyQualified() {
        List<Field> fields = List.of(SIGNAL_DATA_COLLECTION);
        final Configuration config = Configuration.create().with(SIGNAL_DATA_COLLECTION, "schema.table").build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("DBZ-9001")
    public void shouldNotFailValidationDueToSignalDataCollectionFullyQualified() {
        List<Field> fields = List.of(SIGNAL_DATA_COLLECTION);
        final Configuration config = Configuration.create().with(SIGNAL_DATA_COLLECTION, "db.schema.table").build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    public void shouldFailValidationWhenDeferredTransactionStartEnabledWithLob() {
        List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START);
        final Configuration config = Configuration.create()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                .with(OracleConnectorConfig.LOB_ENABLED, true)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    public void shouldPassValidationWhenDeferredTransactionStartEnabledWithoutLob() {
        List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START);
        final Configuration config = Configuration.create()
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                .with(OracleConnectorConfig.LOB_ENABLED, false)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    public void shouldDisableDeferredTransactionStartWithUnbufferedAdapter() {
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer_unbuffered")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.isDeferredLogMinerTransactionStartBehaviorEnabled()).isFalse();
    }

    @Test
    public void shouldResolveDeferredTransactionStartViaDeprecatedAlias() {
        List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START);
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, "logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.MEMORY)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, true)
                .build();

        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.isDeferredLogMinerTransactionStartBehaviorEnabled()).isTrue();
    }

    @Test
    public void shouldReturnDefaultDeferredTransactionRetention() {
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningDeferredTransactionRetention()).isEqualTo(Duration.ofHours(24));
    }

    @Test
    public void shouldReturnCustomDeferredTransactionRetention() {
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DEFERRED_TRANSACTION_RETENTION_MS, 3_600_000L)
                .build();
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningDeferredTransactionRetention()).isEqualTo(Duration.ofHours(1));
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldFailValidationWhenUsernameTrackingDisabledWithUsernameIncludeList() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, false)
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_INCLUDE_LIST, "DEBEZIUM")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldFailValidationWhenUsernameTrackingDisabledWithUsernameExcludeList() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, false)
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldFailValidationWhenClientIdTrackingDisabledWithClientIdIncludeList() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, false)
                .with(OracleConnectorConfig.LOG_MINING_CLIENTID_INCLUDE_LIST, "client1")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldFailValidationWhenClientIdTrackingDisabledWithClientIdExcludeList() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, false)
                .with(OracleConnectorConfig.LOG_MINING_CLIENTID_EXCLUDE_LIST, "client1")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldFailValidationWhenTrackingDisabledWithFiltersForUnbufferedAdapter() {
        final Configuration config = logMinerConfig("logminer_unbuffered")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, false)
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldPassValidationWhenTrackingDisabledWithoutFilters() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, false)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, false)
                .build();

        final List<Field> fields = List.of(
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME,
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldPassValidationWhenTrackingEnabledWithFilters() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                .with(OracleConnectorConfig.LOG_MINING_CLIENTID_EXCLUDE_LIST, "client1")
                .build();

        final List<Field> fields = List.of(
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME,
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2473")
    public void shouldPassValidationWhenTrackingDisabledWithFiltersForNonLogMinerAdapter() {
        final Configuration config = logMinerConfig("xstream")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME, false)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID, false)
                .with(OracleConnectorConfig.LOG_MINING_USERNAME_EXCLUDE_LIST, "DEBEZIUM")
                .with(OracleConnectorConfig.LOG_MINING_CLIENTID_EXCLUDE_LIST, "client1")
                .build();

        final List<Field> fields = List.of(
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_USERNAME,
                OracleConnectorConfig.LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    @FixFor("dbz#2598")
    public void testStrategiesWhoseDictionaryCanDriftFromTheRedoBeingMined() {
        // Mining leans on the connector's own relational model for these strategies, because LogMiner
        // can report an object that its data dictionary does not describe. A strategy added without
        // deciding which side it falls on should fail here rather than silently drop such events.
        assertThat(Stream.of(OracleConnectorConfig.LogMiningStrategy.values())
                .filter(OracleConnectorConfig.LogMiningStrategy::isDictionaryMismatchPossible))
                .containsExactlyInAnyOrder(
                        OracleConnectorConfig.LogMiningStrategy.HYBRID,
                        OracleConnectorConfig.LogMiningStrategy.DICTIONARY_FROM_FILE);
    }

    @Test
    @FixFor("debezium/dbz#2984")
    @SuppressWarnings("deprecation")
    public void shouldWarnButPassValidationWhenRemovedCteQueryModeIsEnabled() {
        final LogInterceptor logInterceptor = new LogInterceptor(OracleConnectorConfig.class);
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_USE_CTE_QUERY, true)
                .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "none")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_USE_CTE_QUERY);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(logInterceptor.containsWarnMessage("is no longer supported, the CTE query mode has been removed")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2984")
    @SuppressWarnings("deprecation")
    public void shouldNotDisableWindowMaxMsWhenRemovedCteQueryModeIsEnabled() {
        final LogInterceptor logInterceptor = new LogInterceptor(OracleConnectorConfig.class);
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_USE_CTE_QUERY, true)
                .with(OracleConnectorConfig.LOG_MINING_QUERY_FILTER_MODE, "in")
                .with(OracleConnectorConfig.LOG_MINING_WINDOW_MAX_MS, 5000L)
                .build();

        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(config);
        assertThat(connectorConfig.getLogMiningWindowMaxMs()).isEqualTo(Duration.ofMillis(5000L));

        // The removal warning is only raised during validation, not each time the configuration is built
        assertThat(logInterceptor.containsWarnMessage("CTE query mode")).isFalse();
        assertThat(logInterceptor.containsWarnMessage("log.mining.use.cte.query")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3116")
    public void shouldUseDefaultLogMiningPollInterval() {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(logMinerConfig("logminer").build());
        assertThat(connectorConfig.getLogMiningPollInterval()).isEqualTo(Duration.ofSeconds(1));
    }

    @Test
    @FixFor("debezium/dbz#3116")
    public void shouldUseConfiguredLogMiningPollInterval() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_POLL_INTERVAL_MS, 5000L)
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_POLL_INTERVAL_MS);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(new OracleConnectorConfig(config).getLogMiningPollInterval()).isEqualTo(Duration.ofMillis(5000L));
    }

    @Test
    @FixFor("debezium/dbz#3116")
    public void shouldFailValidationWhenLogMiningPollIntervalIsNotPositive() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_POLL_INTERVAL_MS, 0L)
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_POLL_INTERVAL_MS);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2943")
    @SuppressWarnings("deprecation")
    public void shouldWarnButPassValidationWhenRemovedSchemaChangesCacheOptionsAreSet() {
        final LogInterceptor logInterceptor = new LogInterceptor(OracleConnectorConfig.class);
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_SCHEMA_CHANGES, "<local-cache/>")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG, "<cache/>")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_SCHEMA_CHANGES,
                OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The 'log.mining.buffer.infinispan.cache.schema_changes' option is no longer used")).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The 'log.mining.buffer.ehcache.schemachanges.config' option is no longer used")).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2943")
    @SuppressWarnings("deprecation")
    public void shouldNotRequireRemovedSchemaChangesCacheOptions() {
        final LogInterceptor logInterceptor = new LogInterceptor(OracleConnectorConfig.class);
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED)
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_SCHEMA_CHANGES,
                OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(logInterceptor.containsWarnMessage("schema changes cache has been removed")).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldCompressTheLogMiningBufferWithLz4ByDefault() {
        final OracleConnectorConfig connectorConfig = new OracleConnectorConfig(logMinerConfig("logminer").build());
        assertThat(connectorConfig.getLogMiningBufferCompression()).isEqualTo(OracleConnectorConfig.LogMiningBufferCompression.LZ4);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldUseConfiguredLogMiningBufferCompression() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_COMPRESSION, "none")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_COMPRESSION);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(new OracleConnectorConfig(config).getLogMiningBufferCompression()).isEqualTo(OracleConnectorConfig.LogMiningBufferCompression.NONE);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldFailValidationWhenLogMiningBufferCompressionIsNotKnown() {
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_COMPRESSION, "true")
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_COMPRESSION);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldFailValidationWhenLogMiningBufferGrowthMaxIsBelowTheMinimum() {
        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_BUFFER_GROWTH_MAX);

        Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_GROWTH_MAX, OracleConnectorConfig.MIN_LOG_MINING_BUFFER_GROWTH_MAX - 1)
                .build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isFalse();

        config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_GROWTH_MAX, OracleConnectorConfig.MIN_LOG_MINING_BUFFER_GROWTH_MAX)
                .build();
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2634")
    @SuppressWarnings("deprecation")
    public void shouldWarnButPassValidationWhenRemovedIncludeInternalEventsOptionIsSet() {
        final LogInterceptor logInterceptor = new LogInterceptor(OracleConnectorConfig.class);
        final Configuration config = logMinerConfig("logminer")
                .with(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS_REMOVED, false)
                .build();

        final List<Field> fields = List.of(OracleConnectorConfig.LOG_MINING_INCLUDE_INTERNAL_EVENTS_REMOVED);
        assertThat(config.validateAndRecord(fields, LOGGER::error)).isTrue();
        assertThat(logInterceptor.containsWarnMessage("The 'log.mining.include.internal.events' option is no longer used")).isTrue();
        // The option has no effect, INTERNAL events are mined
        assertThat(new OracleConnectorConfig(config).isLogMiningIncludeInternalEvents()).isTrue();
    }

    private static Configuration.Builder logMinerConfig(String adapter) {
        return Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "myserver")
                .with(OracleConnectorConfig.CONNECTOR_ADAPTER, adapter);
    }
}
