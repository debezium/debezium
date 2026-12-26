/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.common.BaseSourceInfo;
import io.debezium.doc.FixFor;
import io.debezium.junit.relational.TestRelationalDatabaseConfig;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import io.debezium.schema.SchemaChangeEvent;

/**
 * Tests that only the streaming data change events have a {@code sequence}, see {@link AbstractSourceInfo#sequence()}.
 */
public class SourceInfoSequenceTest {

    private static final String SEQUENCE = "[\"1\",\"2\"]";

    private TestStructMaker structMaker;
    private TestSourceInfo sourceInfo;

    @BeforeEach
    void beforeEach() {
        final CommonConnectorConfig config = new TestRelationalDatabaseConfig(
                Configuration.create().with(CommonConnectorConfig.TOPIC_PREFIX, "server").build(), null, null, 0);
        structMaker = new TestStructMaker();
        structMaker.init("test", "1.0", config);
        sourceInfo = new TestSourceInfo(config);
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void streamingEventHasTheSequence() {
        assertThat(structMaker.struct(sourceInfo).getString(AbstractSourceInfo.SEQUENCE_KEY)).isEqualTo(SEQUENCE);

        sourceInfo.setSnapshot(SnapshotRecord.FALSE);
        assertThat(structMaker.struct(sourceInfo).getString(AbstractSourceInfo.SEQUENCE_KEY)).isEqualTo(SEQUENCE);
    }

    @ParameterizedTest
    @FixFor("debezium/dbz#3277")
    @EnumSource(value = SnapshotRecord.class, names = "FALSE", mode = EnumSource.Mode.EXCLUDE)
    void eventThatASnapshotReadsHasNoSequence(SnapshotRecord snapshot) {
        sourceInfo.setSnapshot(snapshot);

        assertThat(structMaker.struct(sourceInfo).getString(AbstractSourceInfo.SEQUENCE_KEY)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void schemaChangeEventHasNoSequence() {
        final Struct source = structMaker.struct(sourceInfo);
        final Table table = Table.editor()
                .tableId(new TableId("db", null, "t"))
                .addColumn(Column.editor().name("id").type("INT").create())
                .create();

        final Struct schemaChangeSource = SchemaChangeEvent.ofTableChange(new TableChanges.TableChange(TableChanges.TableChangeType.CREATE, table),
                Map.of(), Map.of(), source, "db", null).getSource();

        assertThat(schemaChangeSource.getString(AbstractSourceInfo.SEQUENCE_KEY)).isNull();
        assertThat(schemaChangeSource.getString(AbstractSourceInfo.SERVER_NAME_KEY)).isEqualTo("server");
        assertThat(schemaChangeSource.getString(AbstractSourceInfo.DATABASE_NAME_KEY)).isEqualTo("db");
        // A field without a value doesn't take its default in the copy
        assertThat(schemaChangeSource.getString(AbstractSourceInfo.SNAPSHOT_KEY)).isNull();
        assertThat(source.getString(AbstractSourceInfo.SEQUENCE_KEY)).isEqualTo(SEQUENCE);
    }

    @Test
    @FixFor("debezium/dbz#3277")
    void sequenceOfFormatsTheElementsAsAJsonArrayOfStrings() {
        assertThat(AbstractSourceInfo.sequenceOf("mysql-bin.000003", 154L, 0, null, "a\"b"))
                .isEqualTo("[\"mysql-bin.000003\",\"154\",\"0\",null,\"a\\\"b\"]");
    }

    private static final class TestSourceInfo extends BaseSourceInfo {

        TestSourceInfo(CommonConnectorConfig config) {
            super(config);
        }

        @Override
        protected Instant timestamp() {
            return Instant.EPOCH;
        }

        @Override
        protected String database() {
            return "db";
        }

        @Override
        protected String sequence() {
            return SEQUENCE;
        }
    }

    private static final class TestStructMaker extends AbstractSourceInfoStructMaker<TestSourceInfo> {

        private Schema schema;

        @Override
        public void init(String connector, String version, CommonConnectorConfig connectorConfig) {
            super.init(connector, version, connectorConfig);
            schema = commonSchemaBuilder().name("io.debezium.connector.test.Source").build();
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public Struct struct(TestSourceInfo sourceInfo) {
            return commonStruct(sourceInfo);
        }
    }
}
