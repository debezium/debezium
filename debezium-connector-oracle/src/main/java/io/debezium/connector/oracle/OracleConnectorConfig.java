/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.ConfigurationNames;
import io.debezium.config.ConnectorConfigValidationHelper;
import io.debezium.config.DependentFieldMatcher;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.config.Field.ValidationOutput;
import io.debezium.config.Instantiator;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.oracle.jdbc.CaptureMode;
import io.debezium.connector.oracle.jdbc.OracleJdbcConfiguration;
import io.debezium.connector.oracle.logminer.buffered.infinispan.RemoteInfinispanCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.packed.ChunkCompressor;
import io.debezium.connector.oracle.logminer.logwriter.LogWriterFlushStrategy;
import io.debezium.connector.oracle.relational.OracleRelationalMetadataFactory;
import io.debezium.connector.oracle.util.OracleUtils;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.HistorizedRelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.util.Strings;

/**
 * Connector configuration for Oracle.
 *
 * @author Gunnar Morling
 */
public class OracleConnectorConfig extends HistorizedRelationalDatabaseConnectorConfig {

    protected static final int DEFAULT_PORT = 1528;
    protected static final int DEFAULT_LOG_FILE_QUERY_MAX_RETRIES = 5;

    protected final static int DEFAULT_TRANSACTION_EVENTS_THRESHOLD = 0;

    protected final static int DEFAULT_QUERY_FETCH_SIZE = 10_000;

    protected final static Duration ARCHIVE_LOG_ONLY_POLL_TIME = Duration.ofMillis(10_000);
    protected final static Duration DEFAULT_LOG_MINING_POLL_INTERVAL = Duration.ofMillis(1_000);

    protected final static long DEFAULT_RESUME_POSITION_INTERVAL = 10_000L;

    public static final int DEFAULT_LOG_MINING_BUFFER_CHUNK_SIZE = 64 * 1024;
    public static final int DEFAULT_LOG_MINING_BUFFER_GROWTH_MAX = 64 * 1024;
    public static final int MIN_LOG_MINING_BUFFER_GROWTH_MAX = 1024;
    public static final int DEFAULT_LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX = 1_000_000;

    public static final Field PORT = RelationalDatabaseConnectorConfig.PORT
            .withDefault(DEFAULT_PORT);

    public static final Field HOSTNAME = RelationalDatabaseConnectorConfig.HOSTNAME
            .withNoValidation()
            .withValidation(OracleConnectorConfig::requiredWhenNoUrl);

    public static final Field PDB_NAME = Field.create(ConfigurationNames.DATABASE_CONFIG_PREFIX + "pdb.name")
            .withDisplayName("PDB name")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withDescription("Name of the pluggable database when working with a multi-tenant set-up. "
                    + "The CDB name must be given via " + DATABASE_NAME.name() + " in this case.");

    /**
     * @deprecated to be removed in Debezium 4.0
     */
    @Deprecated
    public static final String DEPRECATED_XSTREAM_SERVER_NAME = ConfigurationNames.DATABASE_CONFIG_PREFIX + "out.server.name";

    public static final Field XSTREAM_SERVER_NAME = Field.create("xstream.out.server.name")
            .withDisplayName("XStream outbound server name")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .required()
            .withDescription("Name of the XStream Outbound server to connect to.")
            .withDeprecatedAliases(DEPRECATED_XSTREAM_SERVER_NAME);

    public static final Field INTERVAL_HANDLING_MODE = Field.create("interval.handling.mode")
            .withDisplayName("Interval Handling")
            .withEnum(IntervalHandlingMode.class, IntervalHandlingMode.NUMERIC)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withDescription("Specify how INTERVAL columns should be represented in change events, including: "
                    + "'string' represents values as an exact ISO formatted string; "
                    + "'numeric' (default) represents values using the inexact conversion into microseconds");

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode")
            .withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withDescription("The criteria for running a snapshot upon startup of the connector. "
                    + "Select one of the following snapshot options: "
                    + "'always': The connector runs a snapshot every time that it starts. After the snapshot completes, the connector begins to stream changes from the redo logs.; "
                    + "'initial' (default): If the connector does not detect any offsets for the logical server name, it runs a snapshot that captures the current full state of the configured tables. After the snapshot completes, the connector begins to stream changes from the redo logs. "
                    + "'initial_only': The connector performs a snapshot as it does for the 'initial' option, but after the connector completes the snapshot, it stops, and does not stream changes from the redo logs.; "
                    + "'schema_only': If the connector does not detect any offsets for the logical server name, it runs a snapshot that captures only the schema (table structures), but not any table data. After the snapshot completes, the connector begins to stream changes from the redo logs.; "
                    + "'schema_only_recovery': The connector performs a snapshot that captures only the database schema history. The connector then transitions to streaming from the redo logs. Use this setting to restore a corrupted or lost database schema history topic. Do not use if the database schema was modified after the connector stopped.");

    public static final Field SNAPSHOT_LOCKING_MODE = Field.create("snapshot.locking.mode")
            .withDisplayName("Snapshot locking mode")
            .withEnum(SnapshotLockingMode.class, SnapshotLockingMode.SHARED)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withDescription("Controls how the connector holds locks on tables while performing the snapshot. The default is 'shared', "
                    + "which means the connector will hold a ROW SHARE table lock for the duration of the snapshot. The lock allows other sessions "
                    + "to read and write the table and prevents most DDL on it; however, Oracle non-blocking DDL such as ALTER TABLE ADD COLUMN is "
                    + "still permitted and would invalidate the flashback query used to read the table data (ORA-01466). Specifying 'extended' "
                    + "holds a SHARE table lock instead, which prevents all DDL but also blocks writes to the table for the duration of the snapshot. "
                    + "In some cases it may be desirable to avoid locks entirely which can be done by specifying 'none'. This mode is only safe "
                    + "to use if no schema changes are happening while the snapshot is taken.");

    public static final Field CONNECTOR_ADAPTER = Field.create(ConfigurationNames.DATABASE_CONFIG_PREFIX + "connection.adapter")
            .withDisplayName("Connector adapter")
            .withEnum(ConnectorAdapter.class, ConnectorAdapter.LOG_MINER)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDescription("The adapter to use when capturing changes from the database. "
                    + "Options include: "
                    + "'LogMiner': (the default) to capture changes using native Oracle LogMiner with buffered transactions; "
                    + "'LogMiner_Unbuffered': to capture changes using native Oracle LogMiner without buffering; "
                    + "'XStream': to capture changes using Oracle XStreams; "
                    + "'OLR': to capture changes using OpenLogReplicator")
            .withDependents(
                    List.of("LogMiner", "LogMiner_Unbuffered"),
                    DependentFieldMatcher.withPrefix("log.mining."),
                    DependentFieldMatcher.exact("database.url", "rac.nodes"))
            .withDependents("XStream",
                    DependentFieldMatcher.exact("xstream.out.server.name"))
            .withDependents("OLR",
                    DependentFieldMatcher.withPrefix("openlogreplicator."));

    public static final Field LOG_MINING_STRATEGY = Field.create("log.mining.strategy")
            .withDisplayName("Log Mining Strategy")
            .withEnum(LogMiningStrategy.class, LogMiningStrategy.ONLINE_CATALOG)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateLogMiningStrategy)
            .withDescription("Defines the mining strategy and LogMiner session characteristics: " +
                    "'redo_log_catalog' writes the data dictionary to the redo logs, is deprecated and will be removed in 3.7, " +
                    "'online_catalog' uses the existing data dictionary and operates faster than 'redo_log_catalog' but requires schema changes in lock-step, " +
                    "'hybrid' uses the existing data dictionary, operates faster than 'redo_log_catalog', and supports interleaved schema changes.");

    public static final Field SNAPSHOT_ENHANCEMENT_TOKEN = Field.createInternal("snapshot.enhance.predicate.scn")
            .withDisplayName("A string to replace on snapshot predicate enhancement")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withDescription("A token to replace on snapshot predicate template");

    public static final Field LOG_MINING_TRANSACTION_RETENTION_MS = Field.create("log.mining.transaction.retention.ms")
            .withDisplayName("Log Mining long running transaction retention")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(0L)
            .withValidation(Field::isNonNegativeLong)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDescription("Duration in milliseconds to keep long running transactions in transaction buffer between log mining " +
                    "sessions. By default, all transactions are retained.");

    public static final Field RAC_NODES = Field.create("rac.nodes")
            .withDisplayName("Oracle RAC nodes")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withValidation(OracleConnectorConfig::validateRacNodes)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withDescription("A comma-separated list of RAC node hostnames or ip addresses");

    public static final Field URL = Field.create(ConfigurationNames.DATABASE_CONFIG_PREFIX + "url")
            .withDisplayName("Complete JDBC URL")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .withValidation(OracleConnectorConfig::requiredWhenNoHostname)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withDescription("Complete JDBC URL as an alternative to specifying hostname, port and database provided "
                    + "as a way to support alternative connection scenarios.");

    public static final Field LOG_MINING_LOG_COUNT_MIN = Field.create("log.mining.log.count.min")
            .withDisplayName("Minimum number of logs per redo thread to mine")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(2)
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("Specifies the minimum number of logs to mine per redo thread. " +
                    "Setting this to 0 disables the cap, and all available logs are mined in a single pass.");

    public static final Field LOG_MINING_LOG_COUNT_GROWTH_MAX = Field.create("log.mining.log.count.growth.max")
            .withDisplayName("Maximum automatic growth of the log count per redo thread")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(4)
            .withValidation(Field::isPositiveInteger, OracleConnectorConfig::validateLogMiningLogCountGrowthMax)
            .withDescription("Specifies the maximum number of logs per redo thread the mining window grows to automatically " +
                    "when a long-running transaction holds the window start in place. Defaults to 4. " +
                    "A 'log.mining.log.count.min' above this value takes precedence. " +
                    "The mining window may exceed this count when re-covering previously mined logs; the value bounds automatic growth, not the window itself.");

    public static final Field LOG_MINING_ARCHIVE_LOG_ONLY_MODE = Field.create("log.mining.archive.log.only.mode")
            .withDisplayName("Specifies whether log mining should only target archive logs or both archive and redo logs")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(false)
            .withValidation(OracleConnectorConfig::validateLogMiningArchiveLogOnlyMode)
            .withDescription("When set to 'false', the default, the connector will mine both archive log and redo logs to emit change events. " +
                    "When set to 'true', the connector will only mine archive logs. There are circumstances where its advantageous to only " +
                    "mine archive logs and accept latency in event emission due to frequent revolving redo logs.");

    public static final Field LOG_MINING_ARCHIVE_LOG_ONLY_SCN_POLL_INTERVAL_MS = Field.create("log.mining.archive.log.only.scn.poll.interval.ms")
            .withDisplayName("The interval in milliseconds to wait between polls when SCN is not yet in the archive logs")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(ARCHIVE_LOG_ONLY_POLL_TIME.toMillis())
            .withDescription("The interval in milliseconds to wait between polls checking to see if the SCN is in the archive logs.");

    public static final Field LOG_MINING_POLL_INTERVAL_MS = Field.create("log.mining.poll.interval.ms")
            .withDisplayName("The interval in milliseconds to wait between LogMiner mining passes")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(DEFAULT_LOG_MINING_POLL_INTERVAL.toMillis())
            .withValidation(Field::isPositiveLong)
            .withDescription("The interval in milliseconds that the connector waits between each LogMiner mining pass. " +
                    "Increase this value to reduce how frequently the connector polls the database for changes.");

    public static final Field LOG_MINING_READ_ONLY = Field.create("log.mining.read.only")
            .withDisplayName("Runs the connector in read-only mode")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(Boolean.FALSE)
            .withValidation(OracleConnectorConfig::validateLogMiningReadOnly)
            .withDescription("When set to 'true', the connector will not attempt to flush the LGWR buffer to disk, allowing connecting to read-only databases.")
            .withDeprecatedAliases("internal.log.mining.read.only");

    public static final Field LOG_MINING_PATH_DICTIONARY = Field.create("log.mining.path.dictionary")
            .withDisplayName("Defines the dictionary path for the mining session")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateDictionaryFromFile)
            .withDescription("This is required when using the connector against a read-only database replica.");

    public static final Field CAPTURE_MODE = Field.create("capture.mode")
            .withDisplayName("The streaming capture mode")
            .withEnum(CaptureMode.class, CaptureMode.PRIMARY)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withValidation(OracleConnectorConfig::validateCaptureMode)
            .withDescription("Specifies the capture mode used to capture streaming changes from Oracle" +
                    "'primary' (the default) captures changes from the primary, specified by database.* configurations, " +
                    "'physical_standby' captures changes from a read-only physical standby, specified by secondary.* configurations, " +
                    "'downstream' captures changes from a downstream real-time mining database, specified by secondary.* configurations.");

    public static final Field SECONDARY_DATABASE = Field.create(OracleJdbcConfiguration.SECONDARY_DATABASE.name())
            .withDisplayName("The secondary Oracle instance database name")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withDescription("The secondary Oracle instance database name, if different from primary");

    public static final Field SECONDARY_HOSTNAME = Field.create(OracleJdbcConfiguration.SECONDARY_HOSTNAME.name())
            .withDisplayName("The secondary Oracle instance host name")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateSecondaryStrategy)
            .withDescription("The secondary Oracle instance where changes will be streamed")
            .withDeprecatedAliases("log.mining.readonly.hostname");

    public static final Field SECONDARY_PORT = Field.create(OracleJdbcConfiguration.SECONDARY_PORT.name())
            .withDisplayName("The secondary Oracle instance port")
            .withDefault(DEFAULT_PORT)
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("The secondary Oracle instance port where changes will be streamed");

    public static final Field SECONDARY_URL = Field.create(OracleJdbcConfiguration.SECONDARY_URL.name())
            .withDisplayName("The secondary Oracle instance connection string")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateSecondaryStrategy)
            .withDescription("The secondary Oracle instance connection string URL where changes will be streamed");

    public static final Field LOB_ENABLED = Field.create("lob.enabled")
            .withDisplayName("Specifies whether the connector supports mining LOB fields and operations")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(false)
            .withDescription("When set to 'false', the default, LOB fields will not be captured nor emitted. When set to 'true', the connector " +
                    "will capture LOB fields and emit changes for those fields like any other column type.");

    public static final Field LOG_MINING_USERNAME_INCLUDE_LIST = Field.create("log.mining.username.include.list")
            .withDisplayName("List of users to include from LogMiner query")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Comma separated list of usernames to include from LogMiner query.");

    public static final Field LOG_MINING_USERNAME_EXCLUDE_LIST = Field.create("log.mining.username.exclude.list")
            .withDisplayName("List of users to exclude from LogMiner query")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateUsernameExcludeList)
            .withDescription("Comma separated list of usernames to exclude from LogMiner query.");

    public static final Field ARCHIVE_DESTINATION_NAME = Field.create("archive.destination.name")
            .withDisplayName("Name of the archive log destination to be used for reading archive logs")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDescription("Sets the specific archive log destination as the source for reading archive logs." +
                    "When not set, the connector will automatically select the first LOCAL and VALID destination.");

    public static final Field ARCHIVE_LOG_HOURS = Field.create("archive.log.hours")
            .withDisplayName("Archive Log Hours")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(0)
            .withDescription("The number of hours in the past from SYSDATE to mine archive logs. Using 0 mines all available archive logs");

    public static final Field LOG_MINING_BUFFER_TYPE = Field.create("log.mining.buffer.type")
            .withDisplayName("Controls which buffer type implementation to be used")
            .withEnum(LogMiningBufferType.class, LogMiningBufferType.MEMORY)
            .withValidation(OracleConnectorConfig::validateLogMiningBufferType)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDescription("The buffer type controls how the connector manages buffering transaction data." + System.lineSeparator() +
                    System.lineSeparator() +
                    "memory - Uses the JVM process' heap to buffer all transaction data." + System.lineSeparator() +
                    System.lineSeparator() +
                    "infinispan_embedded - This option uses an embedded Infinispan cache to buffer transaction data and persist it to disk." + System.lineSeparator() +
                    System.lineSeparator() +
                    "infinispan_remote - This option uses a remote Infinispan cluster to buffer transaction data and persist it to disk." + System.lineSeparator() +
                    System.lineSeparator() +
                    "ehcache - Use ehcache in embedded mode to buffer transaction data and persist it to disk.");

    public static final Field LOG_MINING_BUFFER_TRACK_RS_ID = Field.create("log.mining.buffer.track.rs_id")
            .withDisplayName("Toggle whether the 'rs_id' value is tracked and buffered")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withValidation(Field::isRequired)
            .withDescription("This controls whether the 'RS_ID' column values are tracked. " +
                    "When set to true (the default), the 'RS_ID' values are buffered and provided in events when available. " +
                    "When set to false, the 'RS_ID' column is excluded from the LogMiner query and its values are not buffered, " +
                    "reducing both the memory footprint and query bandwidth.");

    public static final Field LOG_MINING_BUFFER_TRACK_CLIENT_ID = Field.create("log.mining.buffer.track.client_id")
            .withDisplayName("Toggle whether the 'client_id' value is tracked and buffered")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withValidation(Field::isRequired, OracleConnectorConfig::validateLogMiningBufferTrackClientId)
            .withDescription("This controls whether the 'CLIENT_ID' column values are tracked. " +
                    "When set to true (the default), the 'CLIENT_ID' values are buffered and provided in events when available. " +
                    "When set to false, the 'CLIENT_ID' column is excluded from the LogMiner query and its values are not buffered, " +
                    "reducing both the memory footprint and query bandwidth.");

    public static final Field LOG_MINING_BUFFER_TRACK_USERNAME = Field.create("log.mining.buffer.track.username")
            .withDisplayName("Toggle whether the 'username' value is tracked and buffered")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withValidation(Field::isRequired, OracleConnectorConfig::validateLogMiningBufferTrackUsername)
            .withDescription("This controls whether the 'USERNAME' column values are tracked. " +
                    "When set to true (the default), the 'USERNAME' values are buffered and provided in events when available. " +
                    "When set to false, the 'USERNAME' column is excluded from the LogMiner query and its values are not buffered, " +
                    "reducing both the memory footprint and query bandwidth.");

    public static final Field LOG_MINING_BUFFER_TRACK_COMMIT_TIMESTAMP = Field.create("log.mining.buffer.track.commit_timestamp")
            .withDisplayName("Toggle whether the 'commit_timestamp' value is tracked and buffered")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withValidation(Field::isRequired)
            .withDescription("This controls whether the 'COMMIT_TIMESTAMP' column values are tracked. " +
                    "When set to true (the default), the 'COMMIT_TIMESTAMP' values are buffered and provided in events when available. " +
                    "When set to false, the 'COMMIT_TIMESTAMP' column is excluded from the LogMiner query and its values are not buffered, " +
                    "reducing both the memory footprint and query bandwidth.");

    public static final Field LOG_MINING_BUFFER_TRACK_START_TIMESTAMP = Field.create("log.mining.buffer.track.start_timestamp")
            .withDisplayName("Toggle whether the 'start_timestamp' value is tracked and buffered")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withValidation(Field::isRequired)
            .withDescription("This controls whether the 'START_TIMESTAMP' column values are tracked. " +
                    "When set to true (the default), the 'START_TIMESTAMP' values are buffered and provided in events when available. " +
                    "When set to false, the 'START_TIMESTAMP' column is excluded from the LogMiner query and its values are not buffered, " +
                    "reducing both the memory footprint and query bandwidth.");

    public static final Field LOG_MINING_BUFFER_TRANSACTION_EVENTS_THRESHOLD = Field.create("log.mining.buffer.transaction.events.threshold")
            .withDisplayName("The maximum number of events a transaction can have before being discarded.")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_TRANSACTION_EVENTS_THRESHOLD)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("The number of events a transaction can include before the transaction is discarded. " +
                    "This is useful for managing buffer memory and/or space when dealing with very large transactions. " +
                    "Changes undone by a rollback to a savepoint count toward the threshold until the transaction commits. " +
                    "Defaults to 0, meaning that no threshold is applied and transactions can have unlimited events.");

    public static final Field LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL = Field.create("log.mining.buffer.infinispan.cache.global")
            .withDisplayName("Infinispan 'global' cache configuration")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateLogMiningInfinispanCacheConfiguration)
            .withDescription("Specifies the XML configuration for the Infinispan 'global' configuration");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_INFINISPAN_CACHE_TRANSACTIONS = Field.create("log.mining.buffer.infinispan.cache.transactions")
            .withDisplayName("Infinispan 'transactions' cache configuration")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateRemovedTransactionsCacheOption)
            .withDescription("No longer used; transactions are kept on the heap and the 'transactions' cache has been removed.");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_INFINISPAN_CACHE_PROCESSED_TRANSACTIONS = Field.create("log.mining.buffer.infinispan.cache.processed_transactions")
            .withDisplayName("Infinispan 'processed-transactions' cache configuration")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateRemovedProcessedTransactionsCacheOption)
            .withDescription("No longer used; recently processed transactions are kept on the heap and the 'processed-transactions' cache has been removed.");

    public static final Field LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS = Field.create("log.mining.buffer.infinispan.cache.events")
            .withDisplayName("Infinispan 'events' cache configurations")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateLogMiningInfinispanCacheConfiguration)
            .withDescription("Specifies the XML configuration for the Infinispan 'events' cache");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_INFINISPAN_CACHE_SCHEMA_CHANGES = Field.create("log.mining.buffer.infinispan.cache.schema_changes")
            .withDisplayName("Infinispan 'schema-changes' cache configuration")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withValidation(OracleConnectorConfig::validateRemovedSchemaChangesCacheOption)
            .withDescription("No longer used; the 'schema-changes' cache has been removed.");

    public static final Field LOG_MINING_BUFFER_DROP_ON_STOP = Field.create("log.mining.buffer.drop.on.stop")
            .withDisplayName("Controls whether the buffer cache is dropped when connector is stopped")
            .withType(Type.BOOLEAN)
            .withDefault(false)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("When set to true the underlying buffer cache is not retained when the connector is stopped. " +
                    "When set to false (the default), the buffer cache is left in place when the connector stops, " +
                    "and the connector clears it when it starts again.");

    public static final Field LOG_MINING_LOG_QUERY_MAX_RETRIES = Field.createInternal("log.mining.log.query.max.retries")
            .withDisplayName("Maximum number of retries before failing to locate redo logs")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_LOG_FILE_QUERY_MAX_RETRIES)
            .withValidation(Field::isPositiveInteger)
            .withDescription("The maximum number of log query retries before throwing an exception that logs cannot be found.");

    public static final Field LOG_MINING_LOG_BACKOFF_INITIAL_DELAY_MS = Field.createInternal("log.mining.log.backoff.initial.delay.ms")
            .withDisplayName("Initial delay when logs cannot yet be found (ms)")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(TimeUnit.SECONDS.toMillis(1))
            .withValidation(Field::isPositiveInteger)
            .withDescription("The initial delay when trying to query database redo logs, given in milliseconds. Defaults to 1 second (1,000 ms).");

    public static final Field LOG_MINING_LOG_BACKOFF_MAX_DELAY_MS = Field.createInternal("log.mining.log.backoff.max.delay.ms")
            .withDisplayName("Maximum delay when logs cannot yet be found (ms)")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(TimeUnit.MINUTES.toMillis(1))
            .withValidation(Field::isPositiveInteger)
            .withDescription("The maximum delay when trying to query database redo logs, given in milliseconds. Defaults to 60 seconds (60,000 ms).");

    public static final Field LOG_MINING_SESSION_MAX_MS = Field.create("log.mining.session.max.ms")
            .withDisplayName("Maximum number of milliseconds of a single LogMiner session")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(TimeUnit.MINUTES.toMillis(0))
            .withValidation(Field::isNonNegativeInteger)
            .withDescription(
                    "The maximum number of milliseconds that a LogMiner session lives for before being restarted. Defaults to 0 (indefinite until a log switch occurs)");

    public static final Field LOG_MINING_WINDOW_MAX_MS = Field.create("log.mining.window.max.ms")
            .withDisplayName("Maximum number of milliseconds that the mining window can span")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(TimeUnit.MINUTES.toMillis(0))
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("The maximum number of milliseconds that the mining window can span. " +
                    "If a transaction remains open for longer than this duration, the mining window start SCN will be advanced " +
                    "to minimize the window size, preventing it from growing indefinitely. Defaults to 0 (disabled).");

    public static final Field LOG_MINING_RESTART_CONNECTION = Field.create("log.mining.restart.connection")
            .withDisplayName("Restarts Oracle database connection when reaching maximum session time or database log switch")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(false)
            .withDescription("Debezium opens a database connection and keeps that connection open throughout the entire streaming phase. " +
                    "In some situations, this can lead to excessive SGA memory usage. " +
                    "By setting this option to 'true' (the default is 'false'), the connector will close and re-open a database connection " +
                    "after every detected log switch or if the log.mining.session.max.ms has been reached.");

    public static final Field LOG_MINING_TRANSACTION_SNAPSHOT_BOUNDARY_MODE = Field.createInternal("log.mining.transaction.snapshot.boundary.mode")
            .withDisplayName("Transaction snapshot boundary mode")
            .withEnum(TransactionSnapshotBoundaryMode.class, TransactionSnapshotBoundaryMode.SKIP)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Specifies how in-progress transactions are to be handled when resolving the snapshot SCN. " + System.lineSeparator() +
                    "all - Captures in-progress transactions from both V$TRANSACTION and starting a LogMiner session near the snapshot SCN." + System.lineSeparator() +
                    "transaction_view_only - Captures in-progress transactions based on data in V$TRANSACTION only. " +
                    "Recently committed transactions near the flashback query SCN won't be included in the snapshot nor streaming." + System.lineSeparator() +
                    "skip - Skips gathering any in-progress transactions.");

    public static final Field LOG_MINING_BLOCKING_SNAPSHOT_BOUNDARY_MODE = Field.create("log.mining.blocking.snapshot.boundary.mode")
            .withDisplayName("Blocking snapshot boundary mode")
            .withEnum(BlockingSnapshotBoundaryMode.class, BlockingSnapshotBoundaryMode.READ_POSITION)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Specifies the SCN that a blocking snapshot reads tables at, when using buffered LogMiner. " + System.lineSeparator() +
                    "read_position - (the default) Reads as of the position that streaming has processed when it pauses for the snapshot, " +
                    "so the snapshot contains every change that streaming emitted before it. " + System.lineSeparator() +
                    "offset - Reads as of the offset SCN, which is held back to the start of the oldest in-progress transaction. " +
                    "Changes committed after that SCN and emitted before the snapshot are missing from the snapshot. " +
                    "This was the behavior before this option was introduced.");

    public static final Field LOG_MINING_QUERY_FILTER_MODE = Field.create("log.mining.query.filter.mode")
            .withDisplayName("Specifies how the filter configuration is applied to the LogMiner database query")
            .withEnum(LogMiningQueryFilterMode.class, LogMiningQueryFilterMode.NONE)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Specifies how the filter configuration is applied to the LogMiner database query. " + System.lineSeparator() +
                    "none - The query does not apply any schema or table filters, all filtering is at runtime by the connector." + System.lineSeparator() +
                    "in - The query uses SQL in-clause expressions to specify the schema or table filters." + System.lineSeparator() +
                    "regex - The query uses Oracle REGEXP_LIKE expressions to specify the schema or table filters." + System.lineSeparator());

    public static final Field LOG_MINING_FLUSH_TABLE_NAME = Field.create("log.mining.flush.table.name")
            .withDisplayName("Specifies the name of the flush table used by the connector")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withDefault("LOG_MINING_FLUSH")
            .withValidation(OracleConnectorConfig::validateLogMiningFlushTableName)
            .withDescription("The name of the flush table used by the connector, defaults to LOG_MINING_FLUSH.");

    public static final Field SOURCE_INFO_STRUCT_MAKER = CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER
            .withDefault(OracleSourceInfoStructMaker.class.getName());

    public static final Field QUERY_FETCH_SIZE = CommonConnectorConfig.QUERY_FETCH_SIZE
            .withDescription(
                    "The maximum number of records that should be loaded into memory while streaming. A value of '0' uses the default JDBC fetch size, defaults to '2000'.")
            .withDefault(DEFAULT_QUERY_FETCH_SIZE);

    public static final Field LOG_MINING_MAX_SCN_DEVIATION_MS = Field.createInternal("log.mining.max.scn.deviation.ms")
            .withDisplayName("Allows applying a time-based deviation to the max mining scn")
            .withType(Type.LONG)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withDefault(0)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("By default, LogMiner will apply no deviation, meaning that the connector can mine up to the CURRENT_SCN. " +
                    "There are situations where this could be problematic if perhaps when asynchronous IO operations are at play. " +
                    "By applying a time-based deviation, for example 3000, the connector will only mine up the SCN that is a result of " +
                    "the formula of TIMESTAMP_TO_SCN(SCN_TO_TIMESTAMP(CURRENT_SCN)-(3000/86400000)). If this SCN is not available, the " +
                    "connector will log a warning and proceed to use the CURRENT_SCN or previously calculated upper SCN regardless. " +
                    "NOTE: This option is internal and should not be used for general use. Using this option will create a net latency " +
                    "on change events increased by the deviation value specified.");

    public static final Field OLR_SOURCE = Field.create("openlogreplicator.source")
            .withDisplayName("The logical source to stream changes from")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .required()
            .withDescription("The configured logical source name in the OpenLogReplicator configuration that is to stream changes");

    public static final Field OLR_HOST = Field.create("openlogreplicator.host")
            .withDisplayName("The hostname of the OpenLogReplicator network service")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .required()
            .withDescription("The hostname of the OpenLogReplicator network service");

    public static final Field OLR_PORT = Field.create("openlogreplicator.port")
            .withDisplayName("The port of the OpenLogReplicator network service")
            .withType(Type.INT)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .required()
            .withDescription("The port of the OpenLogReplicator network service");

    public static final Field LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST = Field.createInternal("log.mining.schema_changes.username.exclude.list")
            .withDisplayName("Username exclusion list for schema changes")
            .withType(Type.STRING)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withDescription("A comma-separated list of usernames that schema changes will be skipped for. Defaults to 'SYS,SYSTEM'.")
            .withDefault("SYS,SYSTEM");

    public static final Field LOG_MINING_INCLUDE_REDO_SQL = Field.create("log.mining.include.redo.sql")
            .withDisplayName("Include the transaction log SQL")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("When enabled, the transaction log REDO SQL will be included in the source information block.")
            .withDefault(false)
            .withValidation(OracleConnectorConfig::validateLogMiningIncludeRedoSql);

    public static final Field LOG_MINING_INCLUDE_INTERNAL_EVENTS = Field.createInternal("log.mining.include.internal.events")
            .withDisplayName("Specifies whether the connector mines INTERNAL events")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withDescription("When 'true', the default, every INTERNAL event is mined and buffered with its transaction, without its redo SQL. "
                    + "The buffered adapter reads them when the transaction commits, to resolve a ROLLBACK TO SAVEPOINT of an out-of-line LOB "
                    + "change and to leave out the abandoned attempt of a statement that Oracle rolled back and ran again. "
                    + "Setting it to 'false' is only meant for diagnosis.");

    @Deprecated
    public static final Field LOG_MINING_INCLUDE_INTERNAL_EVENTS_REMOVED = Field.create("log.mining.include.internal.events")
            .withDisplayName("Specifies whether the connector mines INTERNAL events")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateRemovedIncludeInternalEventsOption)
            .withDescription("No longer used; INTERNAL events are always mined.");

    public static final Field LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG = Field.create("log.mining.buffer.ehcache.global.config")
            .withDisplayName("Defines any global configuration for the Ehcache transaction buffer")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateEhCacheGlobalConfigField)
            .withDescription("Specifies any Ehcache global configurations such as services or persistence. " +
                    "This cannot include <cache/> nor <default-serializers/> tags as these are managed by Debezium.");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_EHCACHE_TRANSACTIONS_CONFIG = Field.create("log.mining.buffer.ehcache.transactions.config")
            .withDisplayName("Defines the partial ehcache configuration for the transaction cache")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateRemovedTransactionsCacheOption)
            .withDescription("No longer used; transactions are kept on the heap and the 'transactions' cache has been removed.");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_EHCACHE_PROCESSED_TRANSACTIONS_CONFIG = Field.create("log.mining.buffer.ehcache.processedtransactions.config")
            .withDisplayName("Defines the partial ehcache configuration for the processed transaction cache")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateRemovedProcessedTransactionsCacheOption)
            .withDescription("No longer used; recently processed transactions are kept on the heap and the 'processed-transactions' cache has been removed.");

    @Deprecated
    public static final Field LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG = Field.create("log.mining.buffer.ehcache.schemachanges.config")
            .withDisplayName("Defines the partial ehcache configuration for the schema changes cache")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateRemovedSchemaChangesCacheOption)
            .withDescription("No longer used; the schema changes cache has been removed.");

    public static final Field LOG_MINING_BUFFER_EHCACHE_EVENTS_CONFIG = Field.create("log.mining.buffer.ehcache.events.config")
            .withDisplayName("Defines the partial ehcache configuration for the events cache")
            .withType(Type.STRING)
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateEhcacheCacheConfigField)
            .withDescription("Specifies the inner body the Ehcache <cache/> tag for the events cache, but " +
                    "should not include the <key-type/> nor the <value-type/> attributes as these are managed by Debezium.");

    public static final Field OBJECT_ID_CACHE_SIZE = Field.createInternal("object.id.cache.size")
            .withDisplayName("Controls the maximum size of the object ID cache")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withDefault(256)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateObjectIdCacheSize)
            .withDescription("The connector maintains a least-recently used cache of database table object ID to name mappings. "
                    + "This controls the maximum capacity of this cache.");

    public static final Field LOG_MINING_SQL_RELAXED_QUOTE_DETECTION = Field.createInternal("log.mining.sql.relaxed.quote.detection")
            .withDisplayName("Controls whether single-quote detection is relaxed")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withDefault(false)
            .withImportance(Importance.LOW)
            .withDescription("When Oracle is configured to use EXTENDED string sizes, there are some use cases where LogMiner will " +
                    "not escape single quotes within a column value, which will lead to value truncation.");

    public static final Field LOG_MINING_CLIENTID_INCLUDE_LIST = Field.create("log.mining.clientid.include.list")
            .withDisplayName("List of client ids to include from LogMiner query")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Comma separated list of client ids to include from LogMiner query.");

    public static final Field LOG_MINING_CLIENTID_EXCLUDE_LIST = Field.create("log.mining.clientid.exclude.list")
            .withDisplayName("List of client ids to exclude from LogMiner query")
            .withType(Type.STRING)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(OracleConnectorConfig::validateClientIdExcludeList)
            .withDescription("Comma separated list of client ids to exclude from LogMiner query.");

    public static final Field LOG_MINING_RESUME_POSITION_INTERVAL_MS = Field.createInternal("log.mining.resume.position.interval.ms")
            .withDisplayName("The interval that the LogMiner unbuffered resume position is updated")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_RESUME_POSITION_INTERVAL)
            .withValidation(Field::isPositiveLong)
            .withDescription("The interval that the resume position is updated");

    public static final Field SIGNAL_DATA_COLLECTION = CommonConnectorConfig.SIGNAL_DATA_COLLECTION
            .withValidation(OracleConnectorConfig::validateSignalDataCollection);

    public static final Field LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START = Field.create("log.mining.buffer.deferred.transaction.start")
            .withDisplayName("Use deferred transaction start behavior")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(false)
            .withValidation(OracleConnectorConfig::validateDeferredTransactionStart)
            .withDescription("Controls whether transaction start events are deferred when using buffered LogMiner. " +
                    "When enabled, transaction start events are stored in a lightweight metadata map. " +
                    "Transactions are only promoted to the transaction cache when a DML event is observed. " +
                    "The mining window is not pinned by transactions, allowing a block-by-block sliding window.")
            .withDeprecatedAliases("log.mining.buffer.memory.legacy.transaction.start");

    public static final Field LOG_MINING_BUFFER_DEFERRED_TRANSACTION_RETENTION_MS = Field.create("log.mining.buffer.deferred.transaction.retention.ms")
            .withDisplayName("Deferred transaction retention")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(TimeUnit.HOURS.toMillis(24))
            .withValidation(Field::isNonNegativeLong)
            .withDescription("Duration in milliseconds to retain deferred transaction metadata for transactions that never " +
                    "emit a DML event. By default, deferred transaction metadata is retained for 24 hours. " +
                    "This is independent of log.mining.transaction.retention.ms which governs cached transactions with events.");

    public static final Field LOG_MINING_BUFFER_CHUNK_SIZE = Field.create("log.mining.buffer.chunk.size")
            .withDisplayName("Transaction buffer payload chunk size")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_LOG_MINING_BUFFER_CHUNK_SIZE)
            .withValidation(Field::isPositiveInteger)
            .withDescription("The size in bytes of the chunks in which the transaction buffer stores the redo SQL and other " +
                    "values of the consecutive events of a transaction. A full chunk is compressed as " +
                    "log.mining.buffer.compression specifies, and stored on the heap for the memory buffer type, or in the " +
                    "events cache for the Ehcache and Infinispan buffer types.");

    public static final Field LOG_MINING_BUFFER_COMPRESSION = Field.create("log.mining.buffer.compression")
            .withDisplayName("Transaction buffer chunk compression")
            .withEnum(LogMiningBufferCompression.class, LogMiningBufferCompression.LZ4)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Specifies how the transaction buffer compresses a payload chunk once it is full. " +
                    "Compression reduces the space that a transaction's redo SQL occupies, on the heap or in the events cache, " +
                    "at the cost of compressing each chunk while mining and decompressing it when the transaction commits. " + System.lineSeparator() +
                    "lz4 - Chunks are compressed with LZ4." + System.lineSeparator() +
                    "none - Chunks are not compressed, for use where space is plentiful or the stored data does not compress well." + System.lineSeparator());

    public static final Field LOG_MINING_BUFFER_GROWTH_MAX = Field.create("log.mining.buffer.growth.max")
            .withDisplayName("Transaction buffer growth cap")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_LOG_MINING_BUFFER_GROWTH_MAX)
            .withValidation(Field.RangeValidator.atLeast(MIN_LOG_MINING_BUFFER_GROWTH_MAX))
            .withDescription("The most event slots by which the transaction buffer grows the per-event arrays of a " +
                    "transaction at a time. The arrays double until a step reaches this value and grow by this value from then " +
                    "on, which bounds the unused slots of a large transaction. Every buffer type keeps these arrays on the heap. " +
                    "The arrays are copied each time they grow, so a lower value copies the events of a large transaction more " +
                    "often. The value must be at least " + MIN_LOG_MINING_BUFFER_GROWTH_MAX + ".");

    public static final Field LOG_MINING_BUFFER_REREAD_TRANSACTIONS = Field.create("log.mining.buffer.reread.transactions")
            .withDisplayName("Re-read buffered transactions")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(true)
            .withDescription("Controls whether each mining step re-reads buffered transactions from the start of the oldest " +
                    "in-flight transaction while the transaction buffer is not empty. " +
                    "When enabled (the default), changes that LogMiner returns after a mining step with a lower SCN than " +
                    "rows already read are captured. " +
                    "When disabled, the read position advances to the last processed SCN when 'lob.enabled' is false or " +
                    "when 'log.mining.buffer.deferred.transaction.start' is enabled, which reduces re-reads but can silently " +
                    "lose changes to tables with out-of-line LOB or XML columns.");

    public static final Field LEGACY_DECIMAL_HANDLING_STRATEGY = Field.create("legacy.decimal.handling.strategy")
            .withDisplayName("Use legacy decimal handling strategy")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(false)
            .withDescription("Uses the legacy decimal handling behavior before DBZ-7882");

    /**
     * @deprecated the CTE query mode has been removed, this option is only kept to warn users that still set it.
     */
    @Deprecated
    public static final Field LOG_MINING_USE_CTE_QUERY = Field.createInternal("log.mining.use.cte.query")
            .withDisplayName("Use CTE-based query")
            .withType(Type.BOOLEAN)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(false)
            .withValidation(OracleConnectorConfig::validateLogMiningUseCteQuery)
            .withDescription("No longer used; the CTE query mode has been removed.");

    public static final Field LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX = Field.createInternal("log.mining.buffer.processed.transactions.max")
            .withDisplayName("Recently processed transactions cap")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(DEFAULT_LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX)
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("The most recently processed transactions that the transaction buffer remembers, so that their rows are " +
                    "skipped when they are mined again. When the cap is reached, the oldest are forgotten first, which only costs " +
                    "buffering such a transaction again until its commit is recognized. Set to 0 for no cap.");

    public static final Field LOG_MINING_REDO_THREAD_SCN_ADJUSTMENT = Field.createInternal("log.mining.redo.thread.scn.adjustment")
            .withDisplayName("SCN adjustment value")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(1)
            .withDescription("Adjusts the LAST_REDO_SCN from V$THREAD by this value.");

    public static final Field LOG_MINING_HASH_AREA_SIZE = Field.createInternal("log.mining.hash.area.size")
            .withDisplayName("Hash Area Size")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(0)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("Specifies the maximum memory in bytes the LogMiner session can use for performing SQL join operations. " +
                    "Setting this to 0 (the default) uses the database's default HASH_AREA_SIZE.");

    public static final Field LOG_MINING_SORT_AREA_SIZE = Field.createInternal("log.mining.sort.area.size")
            .withDisplayName("Sort Area Size")
            .withType(Type.LONG)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(0)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("Specifies the maximum memory in bytes the LogMiner session can use for performing SQL sort operations. " +
                    "Setting this to 0 (the default) uses the database's default SORT_AREA_SIZE.");

    private static final ConfigDefinition CONFIG_DEFINITION = HistorizedRelationalDatabaseConnectorConfig.CONFIG_DEFINITION.edit()
            .name("Oracle")
            .excluding(
                    SCHEMA_INCLUDE_LIST,
                    SCHEMA_EXCLUDE_LIST,
                    RelationalDatabaseConnectorConfig.TABLE_IGNORE_BUILTIN,
                    CommonConnectorConfig.QUERY_FETCH_SIZE,
                    CommonConnectorConfig.SIGNAL_DATA_COLLECTION)
            .group(Field.Group.CONNECTION, HOSTNAME, PORT, USER, PASSWORD, DATABASE_NAME, QUERY_TIMEOUT_MS, PDB_NAME, XSTREAM_SERVER_NAME)
            .group(Field.Group.CONNECTION, RAC_NODES, URL, SECONDARY_DATABASE, SECONDARY_HOSTNAME, SECONDARY_PORT, SECONDARY_URL)
            .group(Field.Group.CONNECTION_ADVANCED, CONNECTOR_ADAPTER, LOG_MINING_STRATEGY, CAPTURE_MODE, ARCHIVE_LOG_HOURS, LOG_MINING_TRANSACTION_RETENTION_MS,
                    LOG_MINING_ARCHIVE_LOG_ONLY_MODE, LOB_ENABLED, LOG_MINING_USERNAME_INCLUDE_LIST, LOG_MINING_USERNAME_EXCLUDE_LIST, ARCHIVE_DESTINATION_NAME,
                    LOG_MINING_BUFFER_TYPE, LOG_MINING_BUFFER_TRACK_RS_ID, LOG_MINING_BUFFER_TRACK_CLIENT_ID, LOG_MINING_BUFFER_TRACK_USERNAME,
                    LOG_MINING_BUFFER_TRACK_COMMIT_TIMESTAMP, LOG_MINING_BUFFER_TRACK_START_TIMESTAMP,
                    LOG_MINING_BUFFER_DROP_ON_STOP, LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL,
                    LOG_MINING_BUFFER_INFINISPAN_CACHE_TRANSACTIONS, LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS,
                    LOG_MINING_BUFFER_INFINISPAN_CACHE_PROCESSED_TRANSACTIONS, LOG_MINING_BUFFER_INFINISPAN_CACHE_SCHEMA_CHANGES,
                    LOG_MINING_BUFFER_TRANSACTION_EVENTS_THRESHOLD, LOG_MINING_ARCHIVE_LOG_ONLY_SCN_POLL_INTERVAL_MS, LOG_MINING_POLL_INTERVAL_MS,
                    LOG_MINING_LOG_QUERY_MAX_RETRIES, LOG_MINING_LOG_BACKOFF_INITIAL_DELAY_MS,
                    LOG_MINING_LOG_BACKOFF_MAX_DELAY_MS, LOG_MINING_SESSION_MAX_MS, LOG_MINING_WINDOW_MAX_MS, LOG_MINING_TRANSACTION_SNAPSHOT_BOUNDARY_MODE,
                    LOG_MINING_BLOCKING_SNAPSHOT_BOUNDARY_MODE,
                    LOG_MINING_READ_ONLY, LOG_MINING_FLUSH_TABLE_NAME, LOG_MINING_QUERY_FILTER_MODE, LOG_MINING_RESTART_CONNECTION, LOG_MINING_MAX_SCN_DEVIATION_MS,
                    LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST, LOG_MINING_INCLUDE_REDO_SQL, LOG_MINING_INCLUDE_INTERNAL_EVENTS,
                    LOG_MINING_INCLUDE_INTERNAL_EVENTS_REMOVED, OLR_SOURCE, OLR_HOST, OLR_PORT,
                    LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG, LOG_MINING_BUFFER_EHCACHE_TRANSACTIONS_CONFIG, LOG_MINING_BUFFER_EHCACHE_PROCESSED_TRANSACTIONS_CONFIG,
                    LOG_MINING_BUFFER_EHCACHE_SCHEMA_CHANGES_CONFIG, LOG_MINING_BUFFER_EHCACHE_EVENTS_CONFIG,
                    LOG_MINING_SQL_RELAXED_QUOTE_DETECTION, LOG_MINING_CLIENTID_INCLUDE_LIST, LOG_MINING_CLIENTID_EXCLUDE_LIST, LOG_MINING_RESUME_POSITION_INTERVAL_MS,
                    LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START, LOG_MINING_BUFFER_DEFERRED_TRANSACTION_RETENTION_MS, LOG_MINING_BUFFER_REREAD_TRANSACTIONS,
                    LOG_MINING_PATH_DICTIONARY,
                    LOG_MINING_BUFFER_CHUNK_SIZE, LOG_MINING_BUFFER_COMPRESSION, LOG_MINING_BUFFER_GROWTH_MAX,
                    LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX,
                    LOG_MINING_USE_CTE_QUERY,
                    LOG_MINING_REDO_THREAD_SCN_ADJUSTMENT, LOG_MINING_HASH_AREA_SIZE, LOG_MINING_SORT_AREA_SIZE, LOG_MINING_LOG_COUNT_MIN,
                    LOG_MINING_LOG_COUNT_GROWTH_MAX)
            .group(Field.Group.CONNECTOR, INTERVAL_HANDLING_MODE, UNAVAILABLE_VALUE_PLACEHOLDER, BINARY_HANDLING_MODE, SCHEMA_NAME_ADJUSTMENT_MODE,
                    LEGACY_DECIMAL_HANDLING_STRATEGY)
            .group(Field.Group.CONNECTOR_ADVANCED, QUERY_FETCH_SIZE, OBJECT_ID_CACHE_SIZE)
            .group(Field.Group.CONNECTOR_SNAPSHOT, SNAPSHOT_MODE, SNAPSHOT_ENHANCEMENT_TOKEN, SNAPSHOT_LOCKING_MODE)
            .group(Field.Group.CONNECTOR, SOURCE_INFO_STRUCT_MAKER, SIGNAL_DATA_COLLECTION)
            .create();

    /**
     * The set of {@link Field}s defined as part of this configuration.
     */
    public static Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

    public static ConfigDef configDef() {
        return CONFIG_DEFINITION.configDef();
    }

    public static final List<String> EXCLUDED_SCHEMAS = Collections.unmodifiableList(Arrays.asList("appqossys", "audsys",
            "ctxsys", "dvsys", "dbsfwuser", "dbsnmp", "ggsharedcap", "gsmadmin_internal", "lbacsys", "mdsys", "ojvmsys", "olapsys",
            "orddata", "ordsys", "outln", "sys", "system", "vecsys", "wmsys", "xdb"));

    private static final Logger LOGGER = LoggerFactory.getLogger(OracleConnectorConfig.class);

    private final String databaseName;
    private final String pdbName;
    private final String xstreamOutboundServerName;
    private final IntervalHandlingMode intervalHandlingMode;
    private final SnapshotMode snapshotMode;

    private ConnectorAdapter connectorAdapter;
    private final StreamingAdapter streamingAdapter;
    private CaptureMode captureMode;
    private final String snapshotEnhancementToken;
    private final SnapshotLockingMode snapshotLockingMode;
    private final int queryFetchSize;
    private final int objectIdToTableIdCacheSize;
    private final boolean legacyDecimalHandlingStrategy;

    // LogMiner options
    private final LogMiningStrategy logMiningStrategy;
    private final Set<String> racNodes;
    private final Duration archiveLogRetention;
    private final Duration logMiningTransactionRetention;
    private final boolean archiveLogOnlyMode;
    private final Duration archiveLogOnlyScnPollTime;
    private final Duration logMiningPollInterval;
    private final boolean lobEnabled;
    private final Set<String> logMiningUsernameIncludes;
    private final Set<String> logMiningUsernameExcludes;
    private final LogMiningBufferType logMiningBufferType;
    private final long logMiningBufferTransactionEventsThreshold;
    private final boolean logMiningBufferDropOnStop;
    private final int logMiningBufferChunkSize;
    private final LogMiningBufferCompression logMiningBufferCompression;
    private final int logMiningBufferGrowthMax;
    private final int logMiningBufferProcessedTransactionsMax;
    private final int logMiningLogFileQueryMaxRetries;
    private final Duration logMiningInitialDelay;
    private final Duration logMiningMaxDelay;
    private final Duration logMiningMaximumSession;
    private final Duration logMiningWindowMaxMs;
    private final TransactionSnapshotBoundaryMode logMiningTransactionSnapshotBoundaryMode;
    private final BlockingSnapshotBoundaryMode logMiningBlockingSnapshotBoundaryMode;
    private final Boolean logMiningReadOnly;
    private final String logMiningFlushTableName;
    private final LogMiningQueryFilterMode logMiningQueryFilterMode;
    private final Boolean logMiningRestartConnection;
    private final Duration logMiningMaxScnDeviation;
    private final String logMiningInifispanGlobalConfiguration;
    private final Set<String> logMiningSchemaChangesUsernameExcludes;
    private final Boolean logMiningIncludeRedoSql;
    private final boolean logMiningIncludeInternalEvents;
    private final Configuration logMiningEhCacheConfiguration;
    private final boolean logMiningUseSqlRelaxedQuoteDetection;
    private final Set<String> logMiningClientIdIncludes;
    private final Set<String> logMiningClientIdExcludes;
    private final String logMiningPathToDictionary;
    private final OracleJdbcConfiguration oracleJdbcConfig;
    private final Integer logMiningRedoThreadScnAdjustment;
    private final Long logMiningHashAreaSize;
    private final Long logMiningSortAreaSize;
    private final ArchiveDestinationNameResolver destinationNameResolver;
    private final boolean logMiningBufferTrackRsId;
    private final boolean logMiningBufferTrackClientId;
    private final boolean logMiningBufferTrackUsername;
    private final boolean logMiningBufferTrackCommitTimestamp;
    private final boolean logMiningBufferTrackStartTimestamp;
    private final boolean logMiningDeferredTransactionStart;
    private final Duration logMiningDeferredTransactionRetention;
    private final boolean logMiningBufferRereadTransactions;
    private final Integer logMiningMinimumLogCount;
    private final Integer logMiningLogCountGrowthMax;

    private final String openLogReplicatorSource;
    private final String openLogReplicatorHostname;
    private final Integer openLogReplicatorPort;

    private final Duration resumePositionUpdateInterval;

    public OracleConnectorConfig(Configuration config) {
        super(
                OracleConnector.class, config,
                new SystemTablesPredicate(config),
                x -> x.schema() + "." + x.table(),
                true,
                DEFAULT_QUERY_FETCH_SIZE,
                ColumnFilterMode.SCHEMA,
                false);

        this.databaseName = OracleUtils.getObjectName(config.getString(DATABASE_NAME));
        this.pdbName = OracleUtils.getObjectName(config.getString(PDB_NAME));
        this.xstreamOutboundServerName = config.getString(XSTREAM_SERVER_NAME);
        this.intervalHandlingMode = IntervalHandlingMode.parse(config.getString(INTERVAL_HANDLING_MODE));
        this.snapshotMode = SnapshotMode.parse(config.getString(SNAPSHOT_MODE));
        this.snapshotEnhancementToken = config.getString(SNAPSHOT_ENHANCEMENT_TOKEN);
        this.connectorAdapter = ConnectorAdapter.parse(config.getString(CONNECTOR_ADAPTER));
        this.snapshotLockingMode = SnapshotLockingMode.parse(config.getString(SNAPSHOT_LOCKING_MODE), SNAPSHOT_LOCKING_MODE.defaultValueAsString());
        this.lobEnabled = config.getBoolean(LOB_ENABLED);
        this.objectIdToTableIdCacheSize = config.getInteger(OBJECT_ID_CACHE_SIZE);
        this.legacyDecimalHandlingStrategy = config.getBoolean(LEGACY_DECIMAL_HANDLING_STRATEGY);

        this.streamingAdapter = this.connectorAdapter.getInstance(this);
        if (this.streamingAdapter == null) {
            throw new DebeziumException("Unable to instantiate the connector adapter implementation");
        }

        this.captureMode = CaptureMode.parse(config.getString(CAPTURE_MODE));

        this.queryFetchSize = config.getInteger(QUERY_FETCH_SIZE);

        // LogMiner
        this.logMiningStrategy = LogMiningStrategy.parse(config.getString(LOG_MINING_STRATEGY));
        this.racNodes = resolveRacNodes(config);
        this.archiveLogRetention = config.getDuration(ARCHIVE_LOG_HOURS, ChronoUnit.HOURS);
        this.logMiningTransactionRetention = config.getDuration(LOG_MINING_TRANSACTION_RETENTION_MS, ChronoUnit.MILLIS);
        this.archiveLogOnlyMode = config.getBoolean(LOG_MINING_ARCHIVE_LOG_ONLY_MODE);
        this.logMiningUsernameIncludes = Strings.setOfTrimmed(config.getString(LOG_MINING_USERNAME_INCLUDE_LIST), String::new);
        this.logMiningUsernameExcludes = Strings.setOfTrimmed(config.getString(LOG_MINING_USERNAME_EXCLUDE_LIST), String::new);
        this.logMiningBufferType = LogMiningBufferType.parse(config.getString(LOG_MINING_BUFFER_TYPE));
        this.logMiningBufferTransactionEventsThreshold = config.getLong(LOG_MINING_BUFFER_TRANSACTION_EVENTS_THRESHOLD);
        this.logMiningBufferDropOnStop = config.getBoolean(LOG_MINING_BUFFER_DROP_ON_STOP);
        this.logMiningBufferChunkSize = config.getInteger(LOG_MINING_BUFFER_CHUNK_SIZE);
        this.logMiningBufferCompression = LogMiningBufferCompression.parse(config.getString(LOG_MINING_BUFFER_COMPRESSION));
        this.logMiningBufferGrowthMax = config.getInteger(LOG_MINING_BUFFER_GROWTH_MAX);
        this.logMiningBufferProcessedTransactionsMax = config.getInteger(LOG_MINING_BUFFER_PROCESSED_TRANSACTIONS_MAX);
        this.archiveLogOnlyScnPollTime = Duration.ofMillis(config.getInteger(LOG_MINING_ARCHIVE_LOG_ONLY_SCN_POLL_INTERVAL_MS));
        this.logMiningPollInterval = Duration.ofMillis(config.getLong(LOG_MINING_POLL_INTERVAL_MS));
        this.logMiningLogFileQueryMaxRetries = config.getInteger(LOG_MINING_LOG_QUERY_MAX_RETRIES);
        this.logMiningInitialDelay = Duration.ofMillis(config.getLong(LOG_MINING_LOG_BACKOFF_INITIAL_DELAY_MS));
        this.logMiningMaxDelay = Duration.ofMillis(config.getLong(LOG_MINING_LOG_BACKOFF_MAX_DELAY_MS));
        this.logMiningMaximumSession = Duration.ofMillis(config.getLong(LOG_MINING_SESSION_MAX_MS));
        this.logMiningTransactionSnapshotBoundaryMode = TransactionSnapshotBoundaryMode.parse(config.getString(LOG_MINING_TRANSACTION_SNAPSHOT_BOUNDARY_MODE));
        this.logMiningBlockingSnapshotBoundaryMode = BlockingSnapshotBoundaryMode.parse(config.getString(LOG_MINING_BLOCKING_SNAPSHOT_BOUNDARY_MODE));
        this.logMiningReadOnly = config.getBoolean(LOG_MINING_READ_ONLY);
        this.logMiningFlushTableName = config.getString(LOG_MINING_FLUSH_TABLE_NAME);
        this.logMiningQueryFilterMode = LogMiningQueryFilterMode.parse(config.getString(LOG_MINING_QUERY_FILTER_MODE));
        this.logMiningRestartConnection = config.getBoolean(LOG_MINING_RESTART_CONNECTION);
        this.logMiningMaxScnDeviation = Duration.ofMillis(config.getLong(LOG_MINING_MAX_SCN_DEVIATION_MS));
        this.logMiningInifispanGlobalConfiguration = config.getString(LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL);
        this.logMiningSchemaChangesUsernameExcludes = Strings.setOf(config.getString(LOG_MINING_SCHEMA_CHANGES_USERNAME_EXCLUDE_LIST), String::new);
        this.logMiningIncludeRedoSql = config.getBoolean(LOG_MINING_INCLUDE_REDO_SQL);
        this.logMiningIncludeInternalEvents = config.getBoolean(LOG_MINING_INCLUDE_INTERNAL_EVENTS);
        this.logMiningUseSqlRelaxedQuoteDetection = config.getBoolean(LOG_MINING_SQL_RELAXED_QUOTE_DETECTION);
        this.logMiningClientIdIncludes = Strings.setOfTrimmed(config.getString(LOG_MINING_CLIENTID_INCLUDE_LIST), String::new);
        this.logMiningClientIdExcludes = Strings.setOfTrimmed(config.getString(LOG_MINING_CLIENTID_EXCLUDE_LIST), String::new);
        this.logMiningPathToDictionary = config.getString(LOG_MINING_PATH_DICTIONARY);
        this.logMiningWindowMaxMs = Duration.ofMillis(config.getLong(LOG_MINING_WINDOW_MAX_MS));

        this.oracleJdbcConfig = OracleJdbcConfiguration.adaptWithSubset(config);
        this.logMiningRedoThreadScnAdjustment = config.getInteger(LOG_MINING_REDO_THREAD_SCN_ADJUSTMENT);
        this.logMiningHashAreaSize = config.getLong(LOG_MINING_HASH_AREA_SIZE);
        this.logMiningSortAreaSize = config.getLong(LOG_MINING_SORT_AREA_SIZE);
        this.logMiningBufferTrackRsId = config.getBoolean(LOG_MINING_BUFFER_TRACK_RS_ID);
        this.logMiningBufferTrackClientId = config.getBoolean(LOG_MINING_BUFFER_TRACK_CLIENT_ID);
        this.logMiningBufferTrackUsername = config.getBoolean(LOG_MINING_BUFFER_TRACK_USERNAME);
        this.logMiningBufferTrackCommitTimestamp = config.getBoolean(LOG_MINING_BUFFER_TRACK_COMMIT_TIMESTAMP);
        this.logMiningBufferTrackStartTimestamp = config.getBoolean(LOG_MINING_BUFFER_TRACK_START_TIMESTAMP);
        this.logMiningDeferredTransactionStart = config.getBoolean(LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START);
        this.logMiningDeferredTransactionRetention = Duration.ofMillis(config.getLong(LOG_MINING_BUFFER_DEFERRED_TRANSACTION_RETENTION_MS));
        this.logMiningBufferRereadTransactions = config.getBoolean(LOG_MINING_BUFFER_REREAD_TRANSACTIONS);
        this.logMiningMinimumLogCount = config.getInteger(LOG_MINING_LOG_COUNT_MIN);
        this.logMiningLogCountGrowthMax = config.getInteger(LOG_MINING_LOG_COUNT_GROWTH_MAX);

        this.logMiningEhCacheConfiguration = config.subset("log.mining.buffer.ehcache", false);

        final List<String> destinationNames = Strings.listOfTrimmed(config.getString(ARCHIVE_DESTINATION_NAME), String::new);
        this.destinationNameResolver = new ArchiveDestinationNameResolver(destinationNames);

        // OpenLogReplicator
        this.openLogReplicatorSource = config.getString(OLR_SOURCE);
        this.openLogReplicatorHostname = config.getString(OLR_HOST);
        this.openLogReplicatorPort = config.getInteger(OLR_PORT, 0);

        this.resumePositionUpdateInterval = Duration.ofMillis(config.getLong(LOG_MINING_RESUME_POSITION_INTERVAL_MS));
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public String getPdbName() {
        return pdbName;
    }

    /**
     * Returns {@code true} when the connector is configured against a pluggable database
     * (CDB+PDB), i.e. {@link #getPdbName()} is set. Useful at call sites that need to
     * conditionally switch a session to the PDB before issuing user-table queries.
     */
    public boolean isUsingPluggableDatabase() {
        return !Strings.isNullOrBlank(pdbName);
    }

    public String getCatalogName() {
        return pdbName != null ? pdbName : databaseName;
    }

    public String getXStreamOutboundServerName() {
        return xstreamOutboundServerName;
    }

    public IntervalHandlingMode getIntervalHandlingMode() {
        return intervalHandlingMode;
    }

    public SnapshotMode getSnapshotMode() {
        return snapshotMode;
    }

    public Optional<SnapshotLockingMode> getSnapshotLockingMode() {
        return Optional.ofNullable(snapshotLockingMode);
    }

    @Override
    public int getQueryFetchSize() {
        return queryFetchSize;
    }

    @Override
    public HistoryRecordComparator getHistoryRecordComparator() {
        return getAdapter().getHistoryRecordComparator();
    }

    @Override
    public OracleRelationalMetadataFactory getRelationalMetadataFactory() {
        return OracleRelationalMetadataFactory.INSTANCE;
    }

    /**
     * Defines modes of representation of {@code interval} datatype
     */
    public enum IntervalHandlingMode implements EnumeratedValue {

        /**
         * Represents interval as inexact microseconds count
         */
        NUMERIC("numeric"),

        /**
         * Represents interval as ISO 8601 time interval
         */
        STRING("string");

        private final String value;

        IntervalHandlingMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Convert mode name into the logical value
         *
         * @param value the configuration property value ; may not be null
         * @return the matching option, or null if the match is not found
         */
        public static IntervalHandlingMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (IntervalHandlingMode option : IntervalHandlingMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Convert mode name into the logical value
         *
         * @param value the configuration property value ; may not be null
         * @param defaultValue the default value ; may be null
         * @return the matching option or null if the match is not found and non-null default is invalid
         */
        public static IntervalHandlingMode parse(String value, String defaultValue) {
            IntervalHandlingMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    /**
     * The set of predefined SnapshotMode options or aliases.
     */
    public enum SnapshotMode implements EnumeratedValue {

        /**
         * Performs a snapshot of data and schema upon each connector start.
         */
        ALWAYS("always"),

        /**
         * Perform a snapshot of data and schema upon initial startup of a connector.
         */
        INITIAL("initial"),

        /**
         * Perform a snapshot of data and schema upon initial startup of a connector and stop after initial consistent snapshot.
         */
        INITIAL_ONLY("initial_only"),

        /**
         * Perform a snapshot of the schema but no data upon initial startup of a connector.
         */
        NO_DATA("no_data"),

        /**
         * Perform a snapshot of only the database schemas (without data) and then begin reading the redo log at the current redo log position.
         * This can be used for recovery only if the connector has existing offsets and the schema.history.internal.kafka.topic does not exist (deleted).
         * This recovery option should be used with care as it assumes there have been no schema changes since the connector last stopped,
         * otherwise some events during the gap may be processed with an incorrect schema and corrupted.
         */
        RECOVERY("recovery"),

        /**
         * Perform a snapshot when it is needed.
         */
        WHEN_NEEDED("when_needed"),

        /**
         * Allows control over snapshots by setting connectors properties prefixed with 'snapshot.mode.configuration.based'.
         */
        CONFIGURATION_BASED("configuration_based"),

        /**
         * Inject a custom snapshotter, which allows for more control over snapshots.
         */
        CUSTOM("custom");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SnapshotMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (SnapshotMode option : SnapshotMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotMode parse(String value, String defaultValue) {
            SnapshotMode mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    public enum SnapshotLockingMode implements EnumeratedValue {
        /**
         * This mode will allow concurrent access to the table during the snapshot but prevents any
         * session from acquiring a table-level exclusive lock for the duration of the snapshot. This
         * prevents most DDL on the table, but Oracle non-blocking DDL such as {@code ALTER TABLE ADD COLUMN}
         * does not require an exclusive lock and is still permitted.
         */
        SHARED("shared"),

        /**
         * This mode prevents any DDL on the table, including Oracle non-blocking DDL, for the duration
         * of the snapshot. Other sessions can still read the table but any write is blocked until the
         * snapshot completes.
         */
        EXTENDED("extended"),

        /**
         * This mode will avoid using ANY table locks during the snapshot process.
         * This mode should be used carefully only when no schema changes are to occur.
         */
        NONE("none"),

        /**
         * Inject a custom mode, which allows for more control over snapshot locking.
         */
        CUSTOM("custom");

        private final String value;

        SnapshotLockingMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        public boolean usesLocking() {
            return !value.equals(NONE.value);
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @return the matching option, or null if no match is found
         */
        public static SnapshotLockingMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (SnapshotLockingMode option : SnapshotLockingMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @param defaultValue the default value; may be {@code null}
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotLockingMode parse(String value, String defaultValue) {
            SnapshotLockingMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    /**
     * Controls how in-progress transactions that occur just before and at the snapshot boundary
     * are to be handled by the connector when transitioning to the streaming phase.
     */
    public enum TransactionSnapshotBoundaryMode implements EnumeratedValue {
        /**
         * Specifies that the in-progress transaction support at the snapshot boundary should be
         * skipped and that only transactions committed prior to the snapshot SCN and those that
         * are started after the snapshot SCN will be captured.
         */
        SKIP("skip"),

        /**
         * Specifies that in-progress transactions that are available in the {@code V$TRANSACTION}
         * table will be captured and emitted when streaming begins. If a transaction is not in
         * this view, and its changes were not captured by Oracle Flashback query based on the
         * snapshot SCN, that transaction will not be captured.
         */
        TRANSACTION_VIEW_ONLY("transaction_view_only"),

        /**
         * Specifies that in-progress transactions identified in the {@code V$TRANSACTION} table as
         * well as any in-progress transactions as of the current SCN that may have been committed
         * immediately prior to or at the snapshot SCN will be captured. This is done by starting a
         * special LogMiner session to gather these transactions prior to starting the snapshot.
         */
        ALL("all");

        private final String value;

        TransactionSnapshotBoundaryMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @return the matching option, or null if no match is found
         */
        public static TransactionSnapshotBoundaryMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (TransactionSnapshotBoundaryMode option : TransactionSnapshotBoundaryMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @param defaultValue the default value; may be {@code null}
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static TransactionSnapshotBoundaryMode parse(String value, String defaultValue) {
            TransactionSnapshotBoundaryMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    public enum BlockingSnapshotBoundaryMode implements EnumeratedValue {
        /**
         * Specifies that a blocking snapshot reads tables as of the position that streaming has
         * processed when it pauses for the snapshot. Every transaction committed at or before that
         * position has been emitted by streaming and is visible to the snapshot, and every
         * transaction still in progress is invisible to the snapshot and is emitted by streaming
         * when it commits.
         */
        READ_POSITION("read_position"),

        /**
         * Specifies that a blocking snapshot reads tables as of the offset SCN. The offset SCN is
         * held back to the start of the oldest in-progress transaction, so changes committed after
         * it and emitted by streaming before the snapshot are missing from the snapshot.
         */
        OFFSET("offset");

        private final String value;

        BlockingSnapshotBoundaryMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @return the matching option, or null if no match is found
         */
        public static BlockingSnapshotBoundaryMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (BlockingSnapshotBoundaryMode option : BlockingSnapshotBoundaryMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }
    }

    public enum ConnectorAdapter implements EnumeratedValue {

        /**
         * This is based on XStream API.
         */
        XSTREAM("XStream") {
            @Override
            public String getConnectionUrl() {
                return "jdbc:oracle:oci:@${" + JdbcConfiguration.HOSTNAME + "}:${" + JdbcConfiguration.PORT + "}/${" + JdbcConfiguration.DATABASE + "}";
            }

            @Override
            public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
                return Instantiator.getInstanceWithProvidedConstructorType(
                        "io.debezium.connector.oracle.xstream.XStreamAdapter",
                        OracleConnectorConfig.class,
                        connectorConfig);
            }
        },

        /**
         * This is based on LogMiner utility.
         */
        LOG_MINER("LogMiner") {
            @Override
            public String getConnectionUrl() {
                return "jdbc:oracle:thin:@${" + JdbcConfiguration.HOSTNAME + "}:${" + JdbcConfiguration.PORT + "}/${" + JdbcConfiguration.DATABASE + "}";
            }

            @Override
            public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
                return Instantiator.getInstanceWithProvidedConstructorType(
                        "io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerAdapter",
                        OracleConnectorConfig.class,
                        connectorConfig);
            }
        },

        LOG_MINER_UNBUFFERED("LogMiner_Unbuffered") {
            @Override
            public String getConnectionUrl() {
                return "jdbc:oracle:thin:@${" + JdbcConfiguration.HOSTNAME + "}:${" + JdbcConfiguration.PORT + "}/${" + JdbcConfiguration.DATABASE + "}";
            }

            @Override
            public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
                return Instantiator.getInstanceWithProvidedConstructorType(
                        "io.debezium.connector.oracle.logminer.unbuffered.UnbufferedLogMinerAdapter",
                        OracleConnectorConfig.class,
                        connectorConfig);
            }
        },

        /**
         * This is based on OpenLogReplicator project.
         */
        OLR("OLR") {
            @Override
            public String getConnectionUrl() {
                return "jdbc:oracle:thin:@${" + JdbcConfiguration.HOSTNAME + "}:${" + JdbcConfiguration.PORT + "}/${" + JdbcConfiguration.DATABASE + "}";
            }

            @Override
            public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
                return Instantiator.getInstanceWithProvidedConstructorType(
                        "io.debezium.connector.oracle.olr.OpenLogReplicatorAdapter",
                        OracleConnectorConfig.class,
                        connectorConfig);
            }
        };

        public abstract String getConnectionUrl();

        public abstract StreamingAdapter getInstance(OracleConnectorConfig connectorConfig);

        private final String value;

        ConnectorAdapter(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static ConnectorAdapter parse(String value) {
            if (value == null) {
                return ConnectorAdapter.LOG_MINER;
            }
            value = value.trim();
            for (ConnectorAdapter adapter : ConnectorAdapter.values()) {
                if (adapter.getValue().equalsIgnoreCase(value)) {
                    return adapter;
                }
            }
            return null;
        }

        public static ConnectorAdapter parse(String value, String defaultValue) {
            ConnectorAdapter mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    public enum LogMiningStrategy implements EnumeratedValue {

        /**
         * This strategy uses LogMiner with data dictionary in online catalog.
         * This option will not capture DDL, but acts fast on REDO LOG switch events
         */
        ONLINE_CATALOG("online_catalog", false),

        /**
         * This strategy uses LogMiner with data dictionary in REDO LOG files.
         * This option will capture DDL, but will develop some lag on REDO LOG switch event and will eventually catch up
         *
         * @deprecated to be removed in Debezium 3.7, use {@link #HYBRID} or {@link #ONLINE_CATALOG} instead
         */
        @Deprecated
        CATALOG_IN_REDO("redo_log_catalog", false),

        /**
         * This strategy uses LogMiner with data dictionary located in ORACLE read-only server.
         * This option need the path location of the dictionary file.
         * This option is a combination with the {@code redo_log_catalog} strategy.
         */
        DICTIONARY_FROM_FILE("dictionary_from_file", true),

        /**
         * This strategy combines the performance of {@code online_catalog} with the schema capture capabilities of
         * the {@code redo_log_catalog} strategy. If LogMiner fails to reconstruct a DML event, this strategy will
         * default to using Debezium's schema metadata to reconstruct the DML in-flight when LogMiner cannot.
         */
        HYBRID("hybrid", true);

        private final String value;
        private final boolean dictionaryMismatchPossible;

        LogMiningStrategy(String value, boolean dictionaryMismatchPossible) {
            this.value = value;
            this.dictionaryMismatchPossible = dictionaryMismatchPossible;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Whether LogMiner's data dictionary can describe an object differently than the database does,
         * requiring the connector to fall back on its own relational model to resolve the object's name
         * and columns.
         *
         * @return true if the dictionary may not describe the redo being mined, false otherwise
         */
        public boolean isDictionaryMismatchPossible() {
            return dictionaryMismatchPossible;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static LogMiningStrategy parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (LogMiningStrategy adapter : LogMiningStrategy.values()) {
                if (adapter.getValue().equalsIgnoreCase(value)) {
                    return adapter;
                }
            }
            return null;
        }

        public static LogMiningStrategy parse(String value, String defaultValue) {
            LogMiningStrategy mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    public enum LogMiningBufferType implements EnumeratedValue {
        MEMORY("memory"),
        INFINISPAN_EMBEDDED("infinispan_embedded"),
        INFINISPAN_REMOTE("infinispan_remote"),
        EHCACHE("ehcache");

        private final String value;

        LogMiningBufferType(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        public boolean isInfinispan() {
            return INFINISPAN_EMBEDDED.equals(this) || INFINISPAN_REMOTE.equals(this);
        }

        public boolean isInfinispanEmbedded() {
            return INFINISPAN_EMBEDDED.equals(this);
        }

        public boolean isEhcache() {
            return EHCACHE.equals(this);
        }

        public static LogMiningBufferType parse(String value) {
            if (value == null) {
                return null;
            }

            for (LogMiningBufferType option : LogMiningBufferType.values()) {
                if (option.getValue().equalsIgnoreCase(value.trim())) {
                    return option;
                }
            }

            return null;
        }

        public static LogMiningBufferType parseWithDefaultFallback(String value) {
            return parseOrDefault(value, (String) LOG_MINING_BUFFER_TYPE.defaultValue());
        }

        private static LogMiningBufferType parseOrDefault(String value, String defaultValue) {
            LogMiningBufferType bufferType = parse(value);

            if (bufferType == null && defaultValue != null) {
                return parse(defaultValue);
            }

            return bufferType;
        }

    }

    public enum LogMiningBufferCompression implements EnumeratedValue {
        /**
         * A full payload chunk is compressed with LZ4. This is the default.
         */
        LZ4("lz4", ChunkCompressor::lz4),

        /**
         * Payload chunks are not compressed.
         */
        NONE("none", () -> ChunkCompressor.NONE);

        private final String value;
        private final Supplier<ChunkCompressor> compressorSupplier;

        LogMiningBufferCompression(String value, Supplier<ChunkCompressor> compressorSupplier) {
            this.value = value;
            this.compressorSupplier = compressorSupplier;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * @return the compressor that the transaction buffer applies to a full payload chunk
         */
        public ChunkCompressor compressor() {
            return compressorSupplier.get();
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static LogMiningBufferCompression parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (LogMiningBufferCompression compression : LogMiningBufferCompression.values()) {
                if (compression.getValue().equalsIgnoreCase(value)) {
                    return compression;
                }
            }
            return null;
        }
    }

    public enum LogMiningQueryFilterMode implements EnumeratedValue {
        /**
         * This filter mode does not add any predicates to the LogMiner query, all filtering of
         * change data is done at runtime in the connector's Java code. This is the default
         * mode.
         */
        NONE("none"),

        /**
         * This filter mode adds predicates to the LogMiner query, using standard SQL in-clause
         * semantics. This mode expects that the include/exclude connector properties specify
         * schemas and tables without regular expressions.
         *
         * This option may be the best performing option when there is substantially more data in
         * the redo logs compared to the data wanting to be captured at the trade-off that the
         * connector configuration is a bit more verbose with include/exclude filters.
         */
        IN("in"),

        /**
         * This filter mode adds predicates to the LogMiner query, using the Oracle REGEXP_LIKE
         * operator. This mode supports the include/exclude connector properties specifying
         * regular expressions.
         *
         * For the best performance, it's generally a good idea to limit the number of REGEXP_LIKE
         * operators in the query as it's treated similar to the LIKE operator which often does
         * not perform well on large data sets. The number of REGEXP_LIKE operators can be reduced
         * by specifying complex regular expressions where a single expression can potentially
         * match multiple schemas or tables.
         */
        REGEX("regex");

        private final String value;

        LogMiningQueryFilterMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static LogMiningQueryFilterMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (LogMiningQueryFilterMode mode : LogMiningQueryFilterMode.values()) {
                if (mode.getValue().equalsIgnoreCase(value)) {
                    return mode;
                }
            }
            return null;
        }
    }

    /**
     * A {@link TableFilter} that excludes all Oracle system tables.
     *
     * @author Gunnar Morling
     */
    private static class SystemTablesPredicate implements TableFilter {

        /**
         * Pattern that matches temporary analysis tables created by the Compression Advisor subsystem.
         * These tables will be ignored by the connector.
         */
        private final Pattern COMPRESSION_ADVISOR = Pattern.compile("^CMP[3|4]\\$[0-9]+$");

        private final Configuration config;

        SystemTablesPredicate(Configuration config) {
            this.config = config;
        }

        @Override
        public boolean isIncluded(TableId t) {
            return !isExcludedSchema(t) && !isFlushTable(t) && !isCompressionAdvisorTable(t);
        }

        private boolean isExcludedSchema(TableId id) {
            return EXCLUDED_SCHEMAS.contains(id.schema().toLowerCase());
        }

        private boolean isFlushTable(TableId id) {
            return LogWriterFlushStrategy.isFlushTable(id, config.getString(USER), config.getString(LOG_MINING_FLUSH_TABLE_NAME));
        }

        private boolean isCompressionAdvisorTable(TableId id) {
            return COMPRESSION_ADVISOR.matcher(id.table()).matches();
        }
    }

    @Override
    protected SourceInfoStructMaker<? extends AbstractSourceInfo> getSourceInfoStructMaker(Version version) {
        return getSourceInfoStructMaker(SOURCE_INFO_STRUCT_MAKER, Module.name(), Module.version(), this);
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    /**
     * @return the connector adapter enum, use {@link #getAdapter()} for the adapter instance
     */
    public ConnectorAdapter getConnectorAdapter() {
        return connectorAdapter;
    }

    /**
     * @return the streaming adapter implementation
     */
    public StreamingAdapter getAdapter() {
        return streamingAdapter;
    }

    /**
     * @return the streaming capture mode
     */
    public CaptureMode getCaptureMode() {
        return captureMode;
    }

    /**
     * @return {@code true} if the legacy decimal handling behavior is used, {@code false} otherwise
     */
    public boolean isUsingLegacyDecimalHandlingStrategy() {
        return legacyDecimalHandlingStrategy;
    }

    /**
     * @return Log Mining strategy
     */
    public LogMiningStrategy getLogMiningStrategy() {
        return logMiningStrategy;
    }

    /**
     * @return whether Oracle is using RAC
     */
    public Boolean isRacSystem() {
        return !racNodes.isEmpty();
    }

    /**
     * @return set of node hosts or ip addresses used in Oracle RAC
     */
    public Set<String> getRacNodes() {
        return racNodes;
    }

    /**
     * @return String token to replace
     */
    public String getTokenToReplaceInSnapshotPredicate() {
        return snapshotEnhancementToken;
    }

    /**
     * @return the duration that archive logs are scanned for log mining
     */
    public Duration getArchiveLogRetention() {
        return archiveLogRetention;
    }

    public Integer getLogMiningMinimumLogCount() {
        return logMiningMinimumLogCount;
    }

    public Integer getLogMiningLogCountGrowthMax() {
        return logMiningLogCountGrowthMax;
    }

    /**
     * @return the duration for which long running transactions are permitted in the transaction buffer between log switches
     */
    public Duration getLogMiningTransactionRetention() {
        return logMiningTransactionRetention;
    }

    /**
     * @return true if the connector is to mine archive logs only, false to mine all logs.
     */
    public boolean isArchiveLogOnlyMode() {
        return archiveLogOnlyMode;
    }

    /**
     * @return the duration that archive log only will use to wait between polling scn availability
     */
    public Duration getArchiveLogOnlyScnPollTime() {
        return archiveLogOnlyScnPollTime;
    }

    /**
     * @return the duration that the connector waits between each LogMiner mining pass
     */
    public Duration getLogMiningPollInterval() {
        return logMiningPollInterval;
    }

    /**
     * @return true if LOB fields are to be captured; false otherwise to not capture LOB fields.
     */
    public boolean isLobEnabled() {
        return lobEnabled;
    }

    /**
     * @return User names to include from the LogMiner query
     */
    public Set<String> getLogMiningUsernameIncludes() {
        return logMiningUsernameIncludes;
    }

    /**
     * @return User names to exclude from the LogMiner query
     */
    public Set<String> getLogMiningUsernameExcludes() {
        return logMiningUsernameExcludes;
    }

    /**
     * @return archive destination name resolver
     */
    public ArchiveDestinationNameResolver getArchiveDestinationNameResolver() {
        return destinationNameResolver;
    }

    /**
     * @return the log mining buffer type implementation to be used
     */
    public LogMiningBufferType getLogMiningBufferType() {
        return logMiningBufferType;
    }

    /**
     * @return determines whether {@code RS_ID} column values are buffered and tracked
     */
    public boolean isLogMiningBufferTrackRsId() {
        return logMiningBufferTrackRsId;
    }

    /**
     * @return determines whether {@code CLIENT_ID} column values are buffered and tracked
     */
    public boolean isLogMiningBufferTrackClientId() {
        return logMiningBufferTrackClientId;
    }

    /**
     * @return determines whether {@code USERNAME} column values are buffered and tracked
     */
    public boolean isLogMiningBufferTrackUsername() {
        return logMiningBufferTrackUsername;
    }

    /**
     * @return determines whether {@code COMMIT_TIMESTAMP} column values are buffered and tracked
     */
    public boolean isLogMiningBufferTrackCommitTimestamp() {
        return logMiningBufferTrackCommitTimestamp;
    }

    /**
     * @return determines whether {@code START_TIMESTAMP} column values are buffered and tracked
     */
    public boolean isLogMiningBufferTrackStartTimestamp() {
        return logMiningBufferTrackStartTimestamp;
    }

    /**
     * @return the event count threshold for when a transaction should be discarded in the buffer.
     */
    public long getLogMiningBufferTransactionEventsThreshold() {
        return logMiningBufferTransactionEventsThreshold;
    }

    /**
     * @return whether buffer cache should be dropped on connector stop.
     */
    public boolean isLogMiningBufferDropOnStop() {
        return logMiningBufferDropOnStop;
    }

    /**
     * @return the capacity in bytes of a payload chunk of the transaction buffer
     */
    public int getLogMiningBufferChunkSize() {
        return logMiningBufferChunkSize;
    }

    /**
     * @return how the transaction buffer compresses a payload chunk once it is full
     */
    public LogMiningBufferCompression getLogMiningBufferCompression() {
        return logMiningBufferCompression;
    }

    /**
     * @return the most event slots the transaction buffer grows a transaction's per-event arrays by at a time
     */
    public int getLogMiningBufferGrowthMax() {
        return logMiningBufferGrowthMax;
    }

    /**
     * @return the most recently processed transactions the transaction buffer remembers, {@code 0} for no cap
     */
    public int getLogMiningBufferProcessedTransactionsMax() {
        return logMiningBufferProcessedTransactionsMax;
    }

    /**
     * @return the maximum number of retries that should be used to resolve log filenames for mining
     */
    public int getMaximumNumberOfLogQueryRetries() {
        return logMiningLogFileQueryMaxRetries;
    }

    /**
     * @return the initial delay for the log query delay strategy
     */
    public Duration getLogMiningInitialDelay() {
        return logMiningInitialDelay;
    }

    /**
     * @return the maximum delay for the log query delay strategy
     */
    public Duration getLogMiningMaxDelay() {
        return logMiningMaxDelay;
    }

    /**
     * @return the infinispan global conifguration.
     */
    public String getLogMiningInifispanGlobalConfiguration() {
        return logMiningInifispanGlobalConfiguration;
    }

    /**
     * @return the maximum duration for a LogMiner session
     */
    public Optional<Duration> getLogMiningMaximumSession() {
        return logMiningMaximumSession.toMillis() == 0L ? Optional.empty() : Optional.of(logMiningMaximumSession);
    }

    /**
     * @return the maximum duration for the mining window
     */
    public Duration getLogMiningWindowMaxMs() {
        return logMiningWindowMaxMs;
    }

    /**
     * @return how in-progress transactions are the snapshot boundary are to be handled.
     */
    public TransactionSnapshotBoundaryMode getLogMiningTransactionSnapshotBoundaryMode() {
        return logMiningTransactionSnapshotBoundaryMode;
    }

    /**
     * @return the SCN that blocking snapshots read tables at, when using buffered LogMiner
     */
    public BlockingSnapshotBoundaryMode getLogMiningBlockingSnapshotBoundaryMode() {
        return logMiningBlockingSnapshotBoundaryMode;
    }

    /**
     * @return true if log mining should operate in read-only mode.
     */
    public boolean isLogMiningReadOnly() {
        return logMiningReadOnly;
    }

    /**
     * @return the log mining flush table name
     */
    public String getLogMiningFlushTableName() {
        return logMiningFlushTableName;
    }

    /**
     * @return how the LogMiner query include/exclude filters are applied to the query.
     */
    public LogMiningQueryFilterMode getLogMiningQueryFilterMode() {
        return logMiningQueryFilterMode;
    }

    /**
     * @return whether the connector should restart the JDBC connection after log switches or maximum session windows.
     */
    public boolean isLogMiningRestartConnection() {
        return logMiningRestartConnection;
    }

    /**
     * Returns the deviation in milliseconds that should be applied to the end SCN calculation.
     * If this is {@code 0}, then there is no deviation applied.
     *
     * @return the deviation duration.
     */
    public Duration getLogMiningMaxScnDeviation() {
        return logMiningMaxScnDeviation;
    }

    /**
     * Returns the list of usernames that should have schema changes excluded for.
     *
     * @return set of usernames
     */
    public Set<String> getLogMiningSchemaChangesUsernameExcludes() {
        return logMiningSchemaChangesUsernameExcludes;
    }

    /**
     * Returns whether to include the redo SQL in the source information block.
     *
     * @return if redo SQL is included in change events
     */
    public boolean isLogMiningIncludeRedoSql() {
        return logMiningIncludeRedoSql;
    }

    /**
     * @return true if INTERNAL events are to be captured.
     */
    public boolean isLogMiningIncludeInternalEvents() {
        return logMiningIncludeInternalEvents;
    }

    /**
     * Returns the logical source to stream changes from when connecting to OpenLogReplicator.
     *
     * @return the logical source name
     */
    public String getOpenLogReplicatorSource() {
        return openLogReplicatorSource;
    }

    /**
     * Returns the hostname of the OpenLogReplicator network service.
     *
     * @return the hostname of the service
     */
    public String getOpenLogReplicatorHostname() {
        return openLogReplicatorHostname;
    }

    /**
     * Return the port of the OpenLogReplicator network service.
     *
     * @return the port of the service
     */
    public Integer getOpenLogReplicatorPort() {
        return openLogReplicatorPort;
    }

    /**
     * Get the Ehcache buffer configuration, which is all attributes under the configuration prefix
     * "log.mining.buffer.ehcache" namespace, with the prefix removed.
     *
      * @return the ehcache transaction buffer configuration, never {@code null}
     */
    public Configuration getLogMiningEhcacheConfiguration() {
        return logMiningEhCacheConfiguration;
    }

    /**
     * Return the object id to table id cache size
     *
     * @return the maximum size of the object id to table id cache
     */
    public int getObjectIdToTableIdCacheSize() {
        return objectIdToTableIdCacheSize;
    }

    /**
     * Return whether the DML parser should use relaxed quote detection.
     *
     * @return true to use relaxed quote detection, false uses strict parsing rules
     */
    public boolean getLogMiningUseSqlRelaxedQuoteDetection() {
        return logMiningUseSqlRelaxedQuoteDetection;
    }

    /**
     * Get the include list for client identifiers.
     *
     * @return set of client identifier includes
     */
    public Set<String> getLogMiningClientIdIncludes() {
        return logMiningClientIdIncludes;
    }

    /**
     * Get the exclude list for client identifiers.
     *
     * @return set of client identifier exclusions
     */
    public Set<String> getLogMiningClientIdExcludes() {
        return logMiningClientIdExcludes;
    }

    /**
     * The interval that the unbuffered resume position is recalculated.
     */
    public Duration getResumePositionUpdateInterval() {
        return resumePositionUpdateInterval;
    }

    /**
     * Return the log mining path to dictionary.
     *
     * @return the dictionary path
     */
    public String getLogMiningPathToDictionary() {
        return logMiningPathToDictionary;
    }

    @Override
    public OracleJdbcConfiguration getJdbcConfig() {
        return oracleJdbcConfig;
    }

    /**
     * Whether buffered transactions are re-read from the start of the oldest in-flight transaction on each
     * mining step while the transaction buffer is not empty.
     */
    public boolean isLogMiningBufferRereadTransactions() {
        return logMiningBufferRereadTransactions;
    }

    /**
     * Whether deferred LogMiner transaction start behavior is enabled.
     * When enabled, transactions are stored in a lightweight metadata map until a DML event is observed.
     */
    public boolean isDeferredLogMinerTransactionStartBehaviorEnabled() {
        if (ConnectorAdapter.LOG_MINER.equals(getConnectorAdapter())) {
            return logMiningDeferredTransactionStart;
        }
        return false;
    }

    /**
     * @return the duration for which deferred transaction metadata is retained for transactions that never emit events.
     */
    public Duration getLogMiningDeferredTransactionRetention() {
        return logMiningDeferredTransactionRetention;
    }

    /**
     * Adjustment to be subtracted from the {@code LAST_REDO_SCN} in {@code V$THREAD}.
     */
    public Integer getLogMiningRedoThreadScnAdjustment() {
        return logMiningRedoThreadScnAdjustment;
    }

    /**
     * The LogMiner mining connection's hash area size.
     */
    public Long getLogMiningHashAreaSize() {
        return logMiningHashAreaSize;
    }

    /**
     * The LogMiner mining connection's sort area size.
     */
    public Long getLogMiningSortAreaSize() {
        return logMiningSortAreaSize;
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }

    private Set<String> resolveRacNodes(Configuration config) {
        final boolean portProvided = config.hasKey(PORT.name());
        final Set<String> nodes = Strings.setOf(config.getString(RAC_NODES), String::new);
        return nodes.stream().map(node -> {
            if (portProvided && !node.contains(":")) {
                return node + ":" + config.getInteger(PORT);
            }
            else {
                if (!portProvided && !node.contains(":")) {
                    throw new DebeziumException("RAC node '" + node + "' must specify a port.");
                }
                return node;
            }
        }).collect(Collectors.toSet());
    }

    public static int requiredWhenNoUrl(Configuration config, Field field, ValidationOutput problems) {
        // Validates that the field is required but only when an URL field is not present
        if (config.getString(URL) == null) {
            return Field.isRequired(config, field, problems);
        }
        return 0;
    }

    public static int requiredWhenNoHostname(Configuration config, Field field, ValidationOutput problems) {
        // Validates that the field is required but only when an URL field is not present
        if (config.getString(HOSTNAME) == null) {
            return Field.isRequired(config, field, problems);
        }
        return 0;
    }

    public static int validateRacNodes(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            // If no "database.port" is specified, guarantee that "rac.nodes" (if not empty) specifies the
            // port designation for each comma-delimited value.
            final boolean portProvided = config.hasKey(PORT.name());
            if (!portProvided) {
                int errors = 0;
                final Set<String> racNodes = Strings.setOf(config.getString(RAC_NODES), String::new);
                for (String racNode : racNodes) {
                    String[] parts = racNode.split(":");
                    if (parts.length == 1) {
                        problems.accept(field, racNode, "Must be specified as 'ip/hostname:port' since no 'database.port' is provided");
                        errors++;
                    }
                }
                return errors;
            }
        }
        return 0;
    }

    public static int validateDictionaryFromFile(Configuration config, Field field, ValidationOutput problems) {
        // Validates that the field is required but only when the LogMiner strategy is set to DICTIONARY_FROM_FILE
        if (LogMiningStrategy.DICTIONARY_FROM_FILE.equals(LogMiningStrategy.parse(config.getString(LOG_MINING_STRATEGY)))) {
            return Field.isRequired(config, field, problems);
        }
        return 0;
    }

    private static int validateLogMiningBufferType(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            final String bufferTypeName = config.getString(LOG_MINING_BUFFER_TYPE);
            final LogMiningBufferType bufferType = LogMiningBufferType.parse(bufferTypeName);

            if (bufferType == null) {
                if (!Strings.isNullOrBlank(bufferTypeName)) {
                    LOGGER.error("The option '{}' was specified with an invalid configuration value '{}'",
                            LOG_MINING_BUFFER_TYPE.name(),
                            bufferTypeName);
                }
                return 1;
            }
            else if (LogMiningBufferType.INFINISPAN_REMOTE.equals(bufferType)) {
                // Must supply the Hotrod server list property as a minimum when using Infinispan cluster mode
                final String serverList = config.getString(RemoteInfinispanCacheProvider.HOTROD_SERVER_LIST);
                if (Strings.isNullOrEmpty(serverList)) {
                    LOGGER.error("The option '{}' must be supplied when using the buffer type '{}'",
                            RemoteInfinispanCacheProvider.HOTROD_SERVER_LIST,
                            bufferType.name());
                    return 1;
                }
            }
        }
        return 0;
    }

    public static int validateLogMiningInfinispanCacheConfiguration(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            if (LogMiningBufferType.parseWithDefaultFallback(config.getString(LOG_MINING_BUFFER_TYPE)).isInfinispan()) {
                return Field.isRequired(config, field, problems);
            }
        }
        return 0;
    }

    public static int validateLogMiningReadOnly(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            if (config.getBoolean(LOG_MINING_READ_ONLY)) {
                LOGGER.warn("When using '{}', the LogMiner tablespace requires write access for the Oracle background LogMiner process; however, " +
                        "the connector itself will not perform any write operations against the database.", LOG_MINING_READ_ONLY.name());
                final Set<String> racNodes = Strings.setOf(config.getString(RAC_NODES), String::new);
                if (!racNodes.isEmpty()) {
                    LOGGER.warn("The property '{}' is set, but is ignored due to using read-only mode.", RAC_NODES.name());
                }
            }
        }
        return 0;
    }

    public static int validateLogMiningLogCountGrowthMax(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            final int minimumLogCount = config.getInteger(LOG_MINING_LOG_COUNT_MIN);
            final LogMiningStrategy strategy = LogMiningStrategy.parse(config.getString(LOG_MINING_STRATEGY));
            if (minimumLogCount > 0 && (LogMiningStrategy.HYBRID.equals(strategy) || LogMiningStrategy.ONLINE_CATALOG.equals(strategy))) {
                final int growthMax = config.getInteger(field);
                if (minimumLogCount >= growthMax) {
                    LOGGER.warn("The configured '{}' of {} meets or exceeds '{}' of {}; automatic log count growth is disabled " +
                            "and each mining step targets the configured minimum.",
                            LOG_MINING_LOG_COUNT_MIN.name(), minimumLogCount, LOG_MINING_LOG_COUNT_GROWTH_MAX.name(), growthMax);
                }
            }
        }
        return 0;
    }

    public static int validateLogMiningArchiveLogOnlyMode(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            final CaptureMode captureMode = CaptureMode.parse(config.getString(CAPTURE_MODE));
            if (CaptureMode.PHYSICAL_STANDBY == captureMode) {
                final boolean archiveLogOnlyMode = config.getBoolean(LOG_MINING_ARCHIVE_LOG_ONLY_MODE);
                if (!archiveLogOnlyMode) {
                    problems.accept(LOG_MINING_ARCHIVE_LOG_ONLY_MODE, archiveLogOnlyMode,
                            "The '%s' property must be set to 'true' when '%s' is '%s'".formatted(
                                    LOG_MINING_ARCHIVE_LOG_ONLY_MODE, CAPTURE_MODE, CaptureMode.PHYSICAL_STANDBY.getValue()));
                    return 1;
                }
            }
        }
        return 0;
    }

    public static int validateCaptureMode(Configuration config, Field field, ValidationOutput problems) {
        final CaptureMode captureMode = CaptureMode.parse(config.getString(CAPTURE_MODE));
        if (CaptureMode.DOWNSTREAM.equals(captureMode) && isLogMiner(config)) {
            problems.accept(CAPTURE_MODE, config.getString(CAPTURE_MODE), "Downstream mining is currently only supported by XStream");
            return 1;
        }
        return 0;
    }

    public static int validateSecondaryStrategy(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            final boolean hasStandbyHost = !Strings.isNullOrBlank(config.getString(SECONDARY_HOSTNAME));
            final boolean hasStandbyUrl = !Strings.isNullOrEmpty(config.getString(SECONDARY_URL));
            if (isLogMiner(config) && (hasStandbyHost || hasStandbyUrl)) {
                final LogMiningStrategy strategy = LogMiningStrategy.parse(config.getString(LOG_MINING_STRATEGY));
                if (!LogMiningStrategy.DICTIONARY_FROM_FILE.equals(strategy)) {
                    problems.accept(LOG_MINING_STRATEGY, config.getString(LOG_MINING_STRATEGY),
                            String.format("LogMiner secondary streaming currently require '%s' to be set to '%s'.",
                                    LOG_MINING_STRATEGY.name(), LogMiningStrategy.DICTIONARY_FROM_FILE.getValue()));
                    return 1;
                }
            }
        }
        return 0;
    }

    public static int validateLogMiningFlushTableName(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config) && !config.getBoolean(LOG_MINING_READ_ONLY)) {
            return Field.isRequired(config, field, problems);
        }
        return 0;
    }

    public static int validateUsernameExcludeList(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            return ConnectorConfigValidationHelper.validateExcludeField(
                    config, LOG_MINING_USERNAME_INCLUDE_LIST, LOG_MINING_USERNAME_EXCLUDE_LIST, problems);
        }
        return 0;
    }

    public static int validateLogMiningIncludeRedoSql(Configuration config, Field field, ValidationOutput problems) {
        if (config.getBoolean(field) && isLogMiner(config) && config.getBoolean(LOB_ENABLED)) {
            problems.accept(field, config.getBoolean(field), String.format(
                    "The configuration property '%s' cannot be enabled when '%s' is set to true.",
                    field.name(), LOB_ENABLED.name()));
            return 1;
        }
        return 0;
    }

    public static int validateLogMiningStrategy(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            final String strategy = config.getString(LOG_MINING_STRATEGY);
            if (LogMiningStrategy.CATALOG_IN_REDO.equals(LogMiningStrategy.parse(strategy))) {
                LOGGER.warn("The '{}' mining strategy '{}' is deprecated and will be removed in a future version. " +
                        "Please consider using the '{}' or '{}' strategy instead.",
                        LOG_MINING_STRATEGY.name(), strategy,
                        LogMiningStrategy.HYBRID.getValue(), LogMiningStrategy.ONLINE_CATALOG.getValue());
            }
            if (config.getBoolean(LOB_ENABLED)) {
                // When LOB is enabled, the combination is not valid with the hybrid strategy.
                // This is because we currently are not capable of decoding all LOB-based operations in
                // the LogMiner event stream to support CLOB, NCLOB, BLOB, XML, and JSON just yet.
                // This is an ongoing, work-in-progress strategy.
                if (LogMiningStrategy.HYBRID.equals(LogMiningStrategy.parse(strategy))) {
                    problems.accept(LOG_MINING_STRATEGY, strategy,
                            String.format("The hybrid mining strategy is not compatible when enabling '%s'. " +
                                    "Please use a different '%s' or do not enable '%s'.",
                                    LOB_ENABLED.name(), LOG_MINING_STRATEGY.name(), LOB_ENABLED.name()));
                    return 1;
                }
            }
        }
        return 0;
    }

    public static int validateEhCacheGlobalConfigField(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            if (LogMiningBufferType.parseWithDefaultFallback(config.getString(LOG_MINING_BUFFER_TYPE)).isEhcache()) {
                // The string cannot include any `<cache ` or `<default-serializers` tags.
                final String globalConfig = config.getString(LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG, "").toLowerCase();
                if (!Strings.isNullOrEmpty(globalConfig)) {
                    if (globalConfig.contains("<cache") || globalConfig.contains("<default-serializers")) {
                        problems.accept(LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG, globalConfig,
                                "The ehcache global configuration should not contain a <cache/> or <default-serializers/> section");
                        return 1;
                    }
                }
            }
        }
        return 0;
    }

    public static int validateEhcacheConfigFieldRequired(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            if (LogMiningBufferType.parseWithDefaultFallback(config.getString(LOG_MINING_BUFFER_TYPE)).isEhcache()) {
                return Field.isRequired(config, field, problems);
            }
        }
        return 0;
    }

    public static int validateEhcacheCacheConfigField(Configuration config, Field field, ValidationOutput problems) {
        if (isBufferedLogMiner(config)) {
            if (LogMiningBufferType.parseWithDefaultFallback(config.getString(LOG_MINING_BUFFER_TYPE)).isEhcache()) {
                int count = Field.isRequired(config, field, problems);
                final String fieldValue = config.getString(field, "").toLowerCase();
                if (!Strings.isNullOrEmpty(fieldValue)) {
                    if (fieldValue.contains("<cache") || fieldValue.contains("<key-type") || fieldValue.contains("<value-type")) {
                        problems.accept(field, fieldValue,
                                "The ehcache cache configuration should not contain <cache/>, <key-type/>, or <value-type/> sections as these are managed by Debezium");
                        count++;
                    }
                }
                return count;
            }
        }
        return 0;
    }

    public static int validateObjectIdCacheSize(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            int result = Field.isRequired(config, field, problems);
            if (result != 0) {
                return result;
            }
            return Field.isPositiveInteger(config, field, problems);
        }
        return 0;
    }

    public static int validateClientIdExcludeList(Configuration config, Field field, ValidationOutput problems) {
        if (isLogMiner(config)) {
            return ConnectorConfigValidationHelper.validateExcludeField(
                    config, LOG_MINING_CLIENTID_INCLUDE_LIST, LOG_MINING_CLIENTID_EXCLUDE_LIST, problems);
        }
        return 0;
    }

    public static int validateLogMiningBufferTrackUsername(Configuration config, Field field, ValidationOutput problems) {
        return validateTrackedAttributeFilters(config, field, problems, LOG_MINING_USERNAME_INCLUDE_LIST, LOG_MINING_USERNAME_EXCLUDE_LIST);
    }

    public static int validateLogMiningBufferTrackClientId(Configuration config, Field field, ValidationOutput problems) {
        return validateTrackedAttributeFilters(config, field, problems, LOG_MINING_CLIENTID_INCLUDE_LIST, LOG_MINING_CLIENTID_EXCLUDE_LIST);
    }

    private static int validateTrackedAttributeFilters(Configuration config, Field field, ValidationOutput problems, Field includeList, Field excludeList) {
        if (isLogMiner(config) && !config.getBoolean(field)) {
            if (!Strings.isNullOrBlank(config.getString(includeList)) || !Strings.isNullOrBlank(config.getString(excludeList))) {
                problems.accept(field, config.getBoolean(field), String.format(
                        "The configuration property '%s' cannot be disabled when '%s' or '%s' is configured.",
                        field.name(), includeList.name(), excludeList.name()));
                return 1;
            }
        }
        return 0;
    }

    public static int validateSignalDataCollection(Configuration config, Field field, ValidationOutput problems) {
        final String signalDataCollection = config.getString(SIGNAL_DATA_COLLECTION);
        if (!Strings.isNullOrEmpty(signalDataCollection)) {
            final TableId tableId = TableId.parse(signalDataCollection);
            if (Strings.isNullOrEmpty(tableId.catalog())
                    || Strings.isNullOrEmpty(tableId.schema())
                    || Strings.isNullOrEmpty(tableId.table())) {
                problems.accept(SIGNAL_DATA_COLLECTION, signalDataCollection,
                        "Please specify the signal data collection as '<database>.<schema>.<table>'.");
                return 1;
            }
        }
        return 0;
    }

    public static int validateDeferredTransactionStart(Configuration config, Field field, ValidationOutput problems) {
        if (config.getBoolean(LOG_MINING_BUFFER_DEFERRED_TRANSACTION_START)) {
            if (config.getBoolean(LOB_ENABLED)) {
                problems.accept(field, true, String.format(
                        "The configuration property '%s' cannot be enabled when '%s' is set to true.",
                        field.name(), LOB_ENABLED.name()));
                return 1;
            }
        }
        return 0;
    }

    @SuppressWarnings("deprecation")
    public static int validateLogMiningUseCteQuery(Configuration config, Field field, ValidationOutput problems) {
        if (config.getBoolean(LOG_MINING_USE_CTE_QUERY)) {
            // The CTE query mode has been removed, only inform the user that the option has no effect.
            // This is done during validation rather than in the constructor so that it is logged on start-up
            // and not every time a configuration object is created.
            LOGGER.warn("The '{}' option is no longer supported, the CTE query mode has been removed. " +
                    "The connector will use the standard LogMiner query instead, which emits transaction markers " +
                    "for all transactions and honors '{}' if set.",
                    LOG_MINING_USE_CTE_QUERY.name(), LOG_MINING_WINDOW_MAX_MS.name());
        }
        return 0;
    }

    public static int validateRemovedIncludeInternalEventsOption(Configuration config, Field field, ValidationOutput problems) {
        if (config.hasKey(field.name())) {
            // INTERNAL events are always mined, only inform the user that the option has no effect.
            // This is done during validation rather than in the constructor so that it is logged on start-up
            // and not every time a configuration object is created.
            LOGGER.warn("The '{}' option is no longer used, INTERNAL events are always mined, so that ROLLBACK TO SAVEPOINT and statements "
                    + "that Oracle rolls back and runs again are handled correctly. The option can be removed from the configuration.", field.name());
        }
        return 0;
    }

    public static int validateRemovedSchemaChangesCacheOption(Configuration config, Field field, ValidationOutput problems) {
        if (config.hasKey(field.name())) {
            // The schema changes cache has been removed, only inform the user that the option has no effect.
            // This is done during validation rather than in the constructor so that it is logged on start-up
            // and not every time a configuration object is created.
            LOGGER.warn("The '{}' option is no longer used, the schema changes cache has been removed. The option can be removed " +
                    "from the configuration, and an existing 'schema-changes' cache can be deleted.", field.name());
        }
        return 0;
    }

    public static int validateRemovedTransactionsCacheOption(Configuration config, Field field, ValidationOutput problems) {
        if (config.hasKey(field.name())) {
            // The transactions cache has been removed, only inform the user that the option has no effect.
            // This is done during validation rather than in the constructor so that it is logged on start-up
            // and not every time a configuration object is created.
            LOGGER.warn("The '{}' option is no longer used, transaction metadata (not events) are kept on the heap and the 'transactions' cache has been " +
                    "removed. The option can be removed from the configuration, and an existing 'transactions' cache can be deleted.", field.name());
        }
        return 0;
    }

    public static int validateRemovedProcessedTransactionsCacheOption(Configuration config, Field field, ValidationOutput problems) {
        if (config.hasKey(field.name())) {
            // The processed transactions cache has been removed, only inform the user that the option has no effect.
            // This is done during validation rather than in the constructor so that it is logged on start-up
            // and not every time a configuration object is created.
            LOGGER.warn("The '{}' option is no longer used, recently processed transactions are kept on the heap and the " +
                    "'processed-transactions' cache has been removed. The option can be removed from the configuration, and an existing " +
                    "'processed-transactions' cache can be deleted.", field.name());
        }
        return 0;
    }

    private static boolean isBufferedLogMiner(Configuration config) {
        return ConnectorAdapter.LOG_MINER.equals(ConnectorAdapter.parse(config.getString(CONNECTOR_ADAPTER)));
    }

    private static boolean isUnbufferedLogMiner(Configuration config) {
        return ConnectorAdapter.LOG_MINER_UNBUFFERED.equals(ConnectorAdapter.parse(config.getString(CONNECTOR_ADAPTER)));
    }

    private static boolean isLogMiner(Configuration config) {
        return isBufferedLogMiner(config) || isUnbufferedLogMiner(config);
    }
}
