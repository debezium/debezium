/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.Types;
import java.util.List;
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
import io.debezium.connector.jdbc.field.JdbcFieldDescriptor;
import io.debezium.doc.FixFor;
import io.debezium.sink.field.FieldDescriptor;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Unit tests for the binding of binary values by {@link OracleDatabaseDialect}.
 */
@Tag("UnitTests")
class OracleDatabaseDialectBindingTest {

    private static final byte[] DATA = { 1, 2, 3, 4, 5, 6, 7, 8 };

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
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind binary key values without a SQL type")
    void shouldBindKeyWithoutSqlType() {
        assertBinding(true, DATA.clone(), null, DATA);
        assertBinding(true, ByteBuffer.wrap(DATA.clone()), null, DATA);
        assertBinding(true, ByteBuffer.wrap(DATA.clone(), 2, 4), null, new byte[]{ 3, 4, 5, 6 });
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind binary non-key values as BLOB")
    void shouldBindNonKeyAsBlob() {
        assertBinding(false, DATA.clone(), Types.BLOB, DATA);
        assertBinding(false, ByteBuffer.wrap(DATA.clone()), Types.BLOB, DATA);
    }

    @Test
    @FixFor("debezium/dbz#3334")
    @DisplayName("Should bind empty binary key values as BLOB so that they do not become NULL")
    void shouldBindEmptyKeyAsBlob() {
        assertBinding(true, new byte[0], Types.BLOB, new byte[0]);
        assertBinding(true, ByteBuffer.allocate(0), Types.BLOB, new byte[0]);
    }

    private void assertBinding(boolean key, Object value, Integer sqlType, byte[] expected) {
        final JdbcFieldDescriptor field = new JdbcFieldDescriptor(new FieldDescriptor(Schema.BYTES_SCHEMA, "id", key), key);

        final List<ValueBindDescriptor> descriptors = dialect.bindValue(field, 3, value);

        assertThat(descriptors).hasSize(1);
        assertThat(descriptors.get(0).getIndex()).isEqualTo(3);
        assertThat(descriptors.get(0).getTargetSqlType()).isEqualTo(sqlType);
        assertThat((byte[]) descriptors.get(0).getValue()).containsExactly(expected);
    }
}
