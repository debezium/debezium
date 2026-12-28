/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.hibernate.SessionFactory;
import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.registry.StandardServiceRegistry;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.dialect.DatabaseVersion;
import org.hibernate.dialect.OracleDialect;
import org.hibernate.engine.jdbc.connections.internal.UserSuppliedConnectionProviderImpl;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.dialect.DatabaseDialect;
import io.debezium.doc.FixFor;
import io.debezium.sink.column.ColumnDescriptor;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.Timestamp;
import io.debezium.time.ZonedTimestamp;

/**
 * Unit tests for the query binding of temporal values by {@link OracleDatabaseDialect}. A value of a primary key
 * column of type {@code DATE} or {@code TIMESTAMP WITH LOCAL TIME ZONE} is cast to the column type, so that Oracle
 * can use the primary key index.
 */
@Tag("UnitTests")
class OracleDatabaseDialectKeyCastTest {

    private static StandardServiceRegistry registry;
    private static SessionFactory sessionFactory;
    private static DatabaseDialect dialect;

    @BeforeAll
    static void createDialect() {
        // Type resolution needs real Hibernate metadata, but no database connection
        registry = new StandardServiceRegistryBuilder()
                .applySetting(AvailableSettings.DIALECT, new OracleDialect(DatabaseVersion.make(23)))
                .applySetting(AvailableSettings.ALLOW_METADATA_ON_BOOT, false)
                .applySetting(AvailableSettings.CONNECTION_PROVIDER, UserSuppliedConnectionProviderImpl.class.getName())
                .build();
        sessionFactory = new MetadataSources(registry).buildMetadata().buildSessionFactory();
        final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(Map.of(
                "connection.url", "jdbc:oracle:thin:@localhost:1521/unused",
                "connection.username", "unused"));
        dialect = new OracleDatabaseDialect.OracleDatabaseDialectProvider().instantiate(config, sessionFactory);
    }

    @AfterAll
    static void closeDialect() {
        if (sessionFactory != null) {
            sessionFactory.close();
        }
        if (registry != null) {
            StandardServiceRegistryBuilder.destroy(registry);
        }
    }

    @Test
    @FixFor("debezium/dbz#3396")
    @DisplayName("Should cast the value of a DATE key to DATE")
    void shouldCastValueOfDateKey() {
        assertThat(binding("DATE", true, Timestamp.schema(), 946684800000L)).isEqualTo("cast(? as DATE)");
        assertThat(binding("DATE", true, org.apache.kafka.connect.data.Timestamp.SCHEMA, new java.util.Date(946684800000L)))
                .isEqualTo("cast(? as DATE)");
    }

    @Test
    @FixFor("debezium/dbz#3396")
    @DisplayName("Should cast the value of a TIMESTAMP WITH LOCAL TIME ZONE key to the column type")
    void shouldCastValueOfLocalTimeZoneKey() {
        // The type names include the precision, as the Oracle JDBC driver reports them
        assertThat(binding("TIMESTAMP(6) WITH LOCAL TIME ZONE", true, ZonedTimestamp.schema(), "2000-01-01T00:00:00Z"))
                .isEqualTo("cast(? as TIMESTAMP(6) WITH LOCAL TIME ZONE)");
        assertThat(binding("TIMESTAMP(9) WITH LOCAL TIME ZONE", true, ZonedTimestamp.schema(), "2000-01-01T00:00:00Z"))
                .isEqualTo("cast(? as TIMESTAMP(9) WITH LOCAL TIME ZONE)");
    }

    @Test
    @FixFor("debezium/dbz#3396")
    @DisplayName("Should not cast the value of a TIMESTAMP key or a TIMESTAMP WITH TIME ZONE key")
    void shouldNotCastValueOfOtherTemporalKeys() {
        assertThat(binding("TIMESTAMP(6)", true, MicroTimestamp.schema(), 946684800000000L)).isEqualTo("?");
        assertThat(binding("TIMESTAMP(6) WITH TIME ZONE", true, ZonedTimestamp.schema(), "2000-01-01T00:00:00Z"))
                .isEqualTo("?");
    }

    @Test
    @FixFor("debezium/dbz#3396")
    @DisplayName("Should not cast the values of columns that are not part of the primary key")
    void shouldNotCastValueOfNonKeyColumn() {
        assertThat(binding("DATE", false, Timestamp.schema(), 946684800000L)).isEqualTo("?");
        assertThat(binding("TIMESTAMP(6) WITH LOCAL TIME ZONE", false, ZonedTimestamp.schema(), "2000-01-01T00:00:00Z"))
                .isEqualTo("?");
    }

    private String binding(String typeName, boolean primaryKey, Schema schema, Object value) {
        final ColumnDescriptor column = ColumnDescriptor.builder()
                .columnName("K")
                .typeName(typeName)
                .primarykey(primaryKey)
                .build();

        // The same path that builds the text of a statement: the type of the field asks the dialect
        return dialect.getSchemaType(schema).getQueryBinding(column, schema, value);
    }
}
