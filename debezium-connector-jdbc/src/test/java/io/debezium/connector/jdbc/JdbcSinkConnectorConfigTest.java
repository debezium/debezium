/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.hibernate.cfg.AgroalSettings;
import org.hibernate.cfg.AvailableSettings;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Field;
import io.debezium.connector.jdbc.naming.DefaultTableNamingStrategy;
import io.debezium.connector.jdbc.naming.TableNamingStrategy;
import io.debezium.connector.jdbc.naming.TemporaryBackwardCompatibleCollectionNamingStrategyProxy;
import io.debezium.connector.jdbc.util.DebeziumSinkRecordFactory;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.sink.SinkConnectorConfig.PrimaryKeyMode;
import io.debezium.sink.naming.CollectionNamingStrategy;

/**
 * Unit tests for the {@link JdbcSinkConnectorConfig} class.
 *
 * @author Chris Cranford
 */
@Tag("UnitTests")
public class JdbcSinkConnectorConfigTest extends AbstractBaseJdbcSinkTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(JdbcSinkConnectorConfigTest.class);

    @Test
    public void testMissingRequiredConfigurationPropertiesFail() {
        final Field connectionUrl = JdbcSinkConnectorConfig.CONNECTION_URL_FIELD;
        final Field connectionUserName = JdbcSinkConnectorConfig.CONNECTION_USER_FIELD;
        final Field connectionPassword = JdbcSinkConnectorConfig.CONNECTION_PASSWORD_FIELD;

        final JdbcSinkConnectorConfig config = getConfig(Collections.emptyMap());
        assertThat(config.validateAndRecord(List.of(connectionUrl, connectionUserName, connectionPassword), LOGGER::error)).isFalse();
    }

    @Test
    public void testNonDefaultInsertModeProperty() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.INSERT_MODE, "upsert");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.INSERT_MODE_FIELD), LOGGER::error)).isFalse();
        assertThat(config.getInsertMode()).isEqualTo(JdbcSinkConnectorConfig.InsertMode.UPSERT);
    }

    @Test
    public void testNonDefaultDeleteEnabledPropertyWithPrimaryKeyModeNone() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "none");

        final JdbcSinkConnectorConfig config = getConfig(properties);

        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.DELETE_ENABLED_FIELD, JdbcSinkConnectorConfig.PRIMARY_KEY_MODE_FIELD), LOGGER::error))
                .isFalse();
    }

    @Test
    public void testNonDefaultDeleteEnabledPropertyWithPrimaryKeyModeRecordValue() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "record_value");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.DELETE_ENABLED_FIELD, JdbcSinkConnectorConfig.PRIMARY_KEY_MODE_FIELD), LOGGER::error))
                .isTrue();
        assertThat(config.isDeleteEnabled()).isTrue();
    }

    @Test
    public void testNonDefaultDeleteEnabledPropertyWithPrimaryKeyModeRecordKey() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "record_key");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.DELETE_ENABLED_FIELD, JdbcSinkConnectorConfig.PRIMARY_KEY_MODE_FIELD), LOGGER::error))
                .isTrue();
        assertThat(config.isDeleteEnabled()).isTrue();
    }

    @Test
    public void testNonDefaultDeleteEnabledPropertyWithPrimaryKeyModeRecordHeader() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.DELETE_ENABLED, "true");
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "record_header");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.DELETE_ENABLED_FIELD, JdbcSinkConnectorConfig.PRIMARY_KEY_MODE_FIELD), LOGGER::error))
                .isTrue();
        assertThat(config.isDeleteEnabled()).isTrue();
    }

    @Test
    public void testNonDefaultTableNameFormatProperty() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.COLLECTION_NAME_FORMAT, "e2e-${topic}");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.COLLECTION_NAME_FORMAT_FIELD), LOGGER::error)).isTrue();
        assertThat(config.getCollectionNameFormat()).isEqualTo("e2e-${topic}");
    }

    @Test
    public void testNonDefaultPrimaryKeyModeProperty() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "record_value");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE_FIELD), LOGGER::error)).isTrue();
        assertThat(config.getPrimaryKeyMode()).isEqualTo(PrimaryKeyMode.RECORD_VALUE);
    }

    @Test
    public void testNonDefaultPrimaryKeyFieldsProperty() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_FIELDS, "id,name");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.PRIMARY_KEY_FIELDS_FIELD), LOGGER::error)).isTrue();
        assertThat(config.getPrimaryKeyFields()).contains("id", "name");
    }

    @Test
    public void testNonDefaultSqlSelverIdentityTableNamesProperty() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.SQLSERVER_IDENTITY_INSERT, "true");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.SQLSERVER_IDENTITY_INSERT_FIELD), LOGGER::error)).isTrue();
        assertThat(config.isSqlServerIdentityInsert()).isTrue();
    }

    @Test
    @FixFor("DBZ-7431")
    public void testOverrideHibernateConfigurationProperties() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PROVIDER, "io.debezium.AcmeConnectionProvider");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc://url");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        final Properties ormProperties = config.getHibernateConfiguration().getProperties();
        assertThat(ormProperties).isNotNull();
        assertThat(ormProperties.get(AvailableSettings.CONNECTION_PROVIDER)).isEqualTo("io.debezium.AcmeConnectionProvider");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL)).isEqualTo("jdbc://url");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_USER)).isEqualTo("user");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_PASSWORD)).isEqualTo("pass");
    }

    @Test
    public void testStarRocksDialectResolverIsRegistered() {
        final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(connectionProperties());
        final Properties ormProperties = config.getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.DIALECT_RESOLVERS))
                .isEqualTo("io.debezium.connector.jdbc.dialect.starrocks.StarRocksDialectResolver");
    }

    @Test
    @FixFor("debezium/dbz#2909")
    public void testSingleStoreGeometryRepairIsOptIn() {
        final Map<String, String> properties = connectionProperties();
        assertThat(new JdbcSinkConnectorConfig(properties).isSingleStoreGeometryRepairEnabled()).isFalse();

        properties.put(JdbcSinkConnectorConfig.SINGLESTORE_GEOMETRY_REPAIR_ENABLED, "true");
        assertThat(new JdbcSinkConnectorConfig(properties).isSingleStoreGeometryRepairEnabled()).isTrue();
    }

    @Test
    public void testStarRocksCatalogNameConfiguresInitialSql() {
        final Map<String, String> properties = connectionProperties();
        properties.put(JdbcSinkConnectorConfig.STARROCKS_CATALOG_NAME, "external_catalog");

        final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(properties);
        final Properties ormProperties = config.getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AgroalSettings.AGROAL_CONFIG_PREFIX + ".initialSQL")).isEqualTo("SET CATALOG external_catalog");

        final Properties defaultProperties = new JdbcSinkConnectorConfig(connectionProperties()).getHibernateConfiguration().getProperties();
        assertThat(defaultProperties.get(AgroalSettings.AGROAL_CONFIG_PREFIX + ".initialSQL")).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = { "external_catalog", "_catalog", "Catalog1", "iceberg" })
    public void testValidStarRocksCatalogNameIsAccepted(String catalogName) {
        final Map<String, String> properties = connectionProperties();
        properties.put(JdbcSinkConnectorConfig.STARROCKS_CATALOG_NAME, catalogName);

        final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.STARROCKS_CATALOG_NAME_FIELD), LOGGER::error)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "cat; DROP DATABASE important",
            "cat`; DROP DATABASE important",
            "1catalog",
            "my-catalog",
            "my catalog",
            "cat.alog" })
    public void testInvalidStarRocksCatalogNameIsRejected(String catalogName) {
        final Map<String, String> properties = connectionProperties();
        properties.put(JdbcSinkConnectorConfig.STARROCKS_CATALOG_NAME, catalogName);

        final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.STARROCKS_CATALOG_NAME_FIELD), LOGGER::error)).isFalse();
    }

    private static Map<String, String> connectionProperties() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc://url");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");
        return properties;
    }

    @Test
    @FixFor("DBZ-8151")
    public void testPrimaryKeyRecordValueDoesNotRequirePrimaryKeyFields() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PROVIDER, "io.debezium.AcmeConnectionProvider");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc://url");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");
        properties.put(JdbcSinkConnectorConfig.INSERT_MODE, "upsert");
        properties.put(JdbcSinkConnectorConfig.PRIMARY_KEY_MODE, "record_value");

        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.INSERT_MODE_FIELD), LOGGER::error)).isTrue();
    }

    @Test
    public void testDeprecatedDatabaseTimeZone() {
        final JdbcSinkConnectorConfig config = getConfig(Map.of(JdbcSinkConnectorConfig.DEPRECATED_DATABASE_TIME_ZONE, "CEST"));
        AtomicReference<String> errorMessage = new AtomicReference<>();
        LogInterceptor logInterceptor = new LogInterceptor(Field.class.getName());
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.USE_TIME_ZONE_FIELD), errorMessage::set)).isTrue();
        assertThat(errorMessage.get()).isNull();
        assertThat(logInterceptor.containsWarnMessage("Using deprecated config option \"database.time_zone\".")).isTrue();
        assertEquals("CEST", config.useTimeZone());
    }

    @Test
    public void testDeprecatedTableNamingStrategy() {
        var properties = Map.of(
                JdbcSinkConnectorConfig.DEPRECATED_TABLE_NAMING_STRATEGY, DefaultTableNamingStrategy.class.getName(),
                JdbcSinkConnectorConfig.DEPRECATED_TABLE_NAME_FORMAT, "kafkadepdep_${topic}");
        final JdbcSinkConnectorConfig config = getConfig(properties);

        AtomicReference<String> errorMessage = new AtomicReference<>();
        LogInterceptor logInterceptor = new LogInterceptor(Field.class.getName());
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.COLLECTION_NAMING_STRATEGY_FIELD), errorMessage::set)).isTrue();
        assertThat(errorMessage.get()).isNull();
        assertThat(logInterceptor.containsWarnMessage("Using deprecated config option \"table.naming.strategy\".")).isTrue();
        assertThat(config.validateAndRecord(List.of(JdbcSinkConnectorConfig.COLLECTION_NAME_FORMAT_FIELD), errorMessage::set)).isTrue();
        assertThat(errorMessage.get()).isNull();
        assertThat(logInterceptor.containsWarnMessage("Using deprecated config option \"table.naming.strategy\".")).isTrue();

        // testing the proxy
        TemporaryBackwardCompatibleCollectionNamingStrategyProxy collectionNamingStrategyProxy = (TemporaryBackwardCompatibleCollectionNamingStrategyProxy) config
                .getCollectionNamingStrategy();
        assertThat(collectionNamingStrategyProxy.resolveCollectionName(new DebeziumSinkRecordFactory().createRecord("database.schema.deptable", config),
                config.getCollectionNameFormat()))
                .isEqualTo("kafkadepdep_database_schema_deptable");

        // testing the original strategy as CollectionNamingStrategy instance
        var originalCollectionNamingStrategy = collectionNamingStrategyProxy.getOriginalStrategy();
        assertThat(originalCollectionNamingStrategy).isInstanceOf(CollectionNamingStrategy.class);
        assertThat(
                originalCollectionNamingStrategy.resolveCollectionName(
                        new DebeziumSinkRecordFactory().createRecord("database.schema.deptable", config),
                        config.getCollectionNameFormat()))
                .isEqualTo("kafkadepdep_database_schema_deptable");

        // testing the original strategy as TableNamingStrategy instance
        assertThat(originalCollectionNamingStrategy).isInstanceOf(TableNamingStrategy.class);
        final TableNamingStrategy tableNamingStrategy;
        if (originalCollectionNamingStrategy instanceof TableNamingStrategy) {
            tableNamingStrategy = (TableNamingStrategy) originalCollectionNamingStrategy;
            assertThat(tableNamingStrategy.resolveTableName(config,
                    new DebeziumSinkRecordFactory().createRecord("database.schema.deptable", config).getOriginalKafkaRecord()))
                    .isEqualTo("kafkadepdep_database_schema_deptable");
        }
        else {
            fail("originalStrategy in the proxy must be instance of TableNamingStrategy");
        }
    }

    @Test
    @FixFor("DBZ-7810")
    public void testEmptyPassword() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PROVIDER, "io.debezium.AcmeConnectionProvider");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc://url");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, ""); // Empty password

        final JdbcSinkConnectorConfig config = getConfig(properties);
        final Properties ormProperties = config.getHibernateConfiguration().getProperties();
        assertThat(ormProperties).isNotNull();
        assertThat(ormProperties.get(AvailableSettings.CONNECTION_PROVIDER)).isEqualTo("io.debezium.AcmeConnectionProvider");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL)).isEqualTo("jdbc://url");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_USER)).isEqualTo("user");
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_PASSWORD)).isNull(); // Password should be null
    }

    @Test
    @FixFor("debezium/dbz#2950")
    public void testDefaultConnectionPoolTimeoutIsInSeconds() {
        final JdbcSinkConnectorConfig config = getConfig(connectionProperties());

        final String timeout = config.getHibernateConfiguration().getProperty(AvailableSettings.AGROAL_IDLE_TIMEOUT);

        assertThat(Duration.parse(timeout)).isEqualTo(Duration.ofSeconds(1800));
    }

    @Test
    @FixFor("debezium/dbz#2950")
    public void testConfiguredConnectionPoolTimeoutIsInSeconds() {
        final Map<String, String> properties = connectionProperties();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_POOL_TIMEOUT, "60");

        final JdbcSinkConnectorConfig config = getConfig(properties);

        final String timeout = config.getHibernateConfiguration().getProperty(AvailableSettings.AGROAL_IDLE_TIMEOUT);

        assertThat(Duration.parse(timeout)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationEnabledByDefault() {
        final JdbcSinkConnectorConfig config = getConfig(connectionProperties());
        assertThat(config.isBatchOptimization()).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationCanBeDisabled() {
        final Map<String, String> properties = connectionProperties();
        properties.put(JdbcSinkConnectorConfig.BATCH_OPTIMIZATION, "false");
        final JdbcSinkConnectorConfig config = getConfig(properties);
        assertThat(config.isBatchOptimization()).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationAppendsMySqlParameter() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:mysql://localhost:3306/testdb");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:mysql://localhost:3306/testdb?rewriteBatchedStatements=true");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationAppendsPostgresParameter() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:postgresql://localhost:5432/testdb");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:postgresql://localhost:5432/testdb?reWriteBatchedInserts=true");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationAppendsSqlServerParameter() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:sqlserver://localhost:1433;databaseName=testdb");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:sqlserver://localhost:1433;databaseName=testdb;useBulkCopyForBatchInsert=true");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationAppendsToMySqlUrlWithExistingParams() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:mysql://localhost:3306/testdb?useSSL=false");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:mysql://localhost:3306/testdb?useSSL=false&rewriteBatchedStatements=true");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationSkipsWhenParameterAlreadyPresent() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:mysql://localhost:3306/testdb?rewriteBatchedStatements=false");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:mysql://localhost:3306/testdb?rewriteBatchedStatements=false");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationDisabledDoesNotModifyUrl() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:mysql://localhost:3306/testdb");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");
        properties.put(JdbcSinkConnectorConfig.BATCH_OPTIMIZATION, "false");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:mysql://localhost:3306/testdb");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationAppendsMariaDbParameter() {
        final Map<String, String> properties = new HashMap<>();
        properties.put(JdbcSinkConnectorConfig.CONNECTION_URL, "jdbc:mariadb://localhost:3306/testdb");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_USER, "user");
        properties.put(JdbcSinkConnectorConfig.CONNECTION_PASSWORD, "pass");

        final Properties ormProperties = new JdbcSinkConnectorConfig(properties).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString())
                .isEqualTo("jdbc:mariadb://localhost:3306/testdb?rewriteBatchedStatements=true");
    }

    @Test
    @FixFor("debezium/dbz#3047")
    public void testBatchOptimizationIgnoresUnknownDriver() {
        final Properties ormProperties = new JdbcSinkConnectorConfig(connectionProperties()).getHibernateConfiguration().getProperties();
        assertThat(ormProperties.get(AvailableSettings.JAKARTA_JDBC_URL).toString()).isEqualTo("jdbc://url");
    }
}
