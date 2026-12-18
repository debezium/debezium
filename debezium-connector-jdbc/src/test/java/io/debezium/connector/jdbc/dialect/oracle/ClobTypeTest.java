/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc.dialect.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.hibernate.SessionFactory;
import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.registry.StandardServiceRegistry;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.dialect.DatabaseVersion;
import org.hibernate.dialect.OracleDialect;
import org.hibernate.engine.jdbc.connections.internal.UserSuppliedConnectionProviderImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.dialect.DatabaseDialect;
import io.debezium.connector.jdbc.type.connect.ConnectStringType;
import io.debezium.sink.valuebinding.ValueBindDescriptor;

/**
 * Checks that {@link OracleDatabaseDialect} binds values of source {@code CLOB} and {@code NCLOB}
 * columns as LOBs, so that strings longer than the {@code VARCHAR2} limit can be written.
 * No database connection is needed.
 */
@Tag("UnitTests")
class ClobTypeTest {

    private static final String LONG_VALUE = "x".repeat(40_000);

    @Test
    @DisplayName("Should bind a long string from a CLOB column as CLOB")
    void shouldBindClobColumnAsClob() {
        final Schema schema = stringSchema("CLOB");
        withDialect(dialect -> {
            assertThat(dialect.getSchemaType(schema)).isSameAs(ClobType.INSTANCE);
            assertThat(dialect.getSchemaType(schema).getTypeName(schema, false)).isEqualTo("clob");

            final List<ValueBindDescriptor> bindings = dialect.getSchemaType(schema).bind(1, schema, LONG_VALUE);
            assertThat(bindings).hasSize(1);
            assertThat(bindings.get(0).getValue()).isEqualTo(LONG_VALUE);
            assertThat(bindings.get(0).getTargetSqlType()).isEqualTo(Types.CLOB);
            return null;
        });
    }

    @Test
    @DisplayName("Should bind a long string from an NCLOB column as NCLOB")
    void shouldBindNClobColumnAsNClob() {
        final Schema schema = stringSchema("NCLOB");
        withDialect(dialect -> {
            assertThat(dialect.getSchemaType(schema)).isSameAs(ClobType.INSTANCE);
            assertThat(dialect.getSchemaType(schema).getTypeName(schema, false)).isEqualTo("nclob");

            final List<ValueBindDescriptor> bindings = dialect.getSchemaType(schema).bind(1, schema, LONG_VALUE);
            assertThat(bindings).hasSize(1);
            assertThat(bindings.get(0).getTargetSqlType()).isEqualTo(Types.NCLOB);
            return null;
        });
    }

    @Test
    @DisplayName("Should bind a null CLOB value without a SQL type")
    void shouldBindNullClobValueWithoutSqlType() {
        final Schema schema = stringSchema("CLOB");
        final List<ValueBindDescriptor> bindings = withDialect(dialect -> dialect.getSchemaType(schema).bind(1, schema, null));
        assertThat(bindings).hasSize(1);
        assertThat(bindings.get(0).getValue()).isNull();
        assertThat(bindings.get(0).getTargetSqlType()).isNull();
    }

    @Test
    @DisplayName("Should keep the string type for strings from other column types")
    void shouldKeepStringTypeForOtherColumns() {
        withDialect(dialect -> {
            assertThat(dialect.getSchemaType(stringSchema("VARCHAR2"))).isSameAs(ConnectStringType.INSTANCE);
            assertThat(dialect.getSchemaType(Schema.OPTIONAL_STRING_SCHEMA)).isSameAs(ConnectStringType.INSTANCE);
            return null;
        });
    }

    private static Schema stringSchema(String columnType) {
        return SchemaBuilder.string().optional().parameter("__debezium.source.column.type", columnType).build();
    }

    private static <T> T withDialect(Function<DatabaseDialect, T> test) {
        StandardServiceRegistry registry = null;
        SessionFactory sessionFactory = null;
        try {
            registry = new StandardServiceRegistryBuilder()
                    .applySetting(AvailableSettings.DIALECT, new OracleDialect(DatabaseVersion.make(19)))
                    .applySetting(AvailableSettings.ALLOW_METADATA_ON_BOOT, false)
                    .applySetting(AvailableSettings.CONNECTION_PROVIDER, UserSuppliedConnectionProviderImpl.class.getName())
                    .build();
            sessionFactory = new MetadataSources(registry).buildMetadata().buildSessionFactory();
            final JdbcSinkConnectorConfig config = new JdbcSinkConnectorConfig(Map.of(
                    "connection.url", "jdbc:oracle:thin:@localhost:1521/unused",
                    "connection.username", "unused"));
            return test.apply(new OracleDatabaseDialect.OracleDatabaseDialectProvider().instantiate(config, sessionFactory));
        }
        finally {
            if (sessionFactory != null) {
                sessionFactory.close();
            }
            if (registry != null) {
                StandardServiceRegistryBuilder.destroy(registry);
            }
        }
    }
}
