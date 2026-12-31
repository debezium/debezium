/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql;

import static io.debezium.junit.EqualityCheck.LESS_THAN;

import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.doc.FixFor;
import io.debezium.junit.SkipWhenDatabaseVersion;
import io.debezium.processors.reselect.ReselectColumnsPostProcessor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;

/**
 * Integration test to verify PgVector types.
 *
 * @author Jiri Pechanec
 */
@SkipWhenDatabaseVersion(check = LESS_THAN, major = 15, reason = "PgVector is tested only with PostgreSQL 15+")
public class VectorDatabaseIT extends AbstractRecordsProducerTest {

    @BeforeEach
    void before() throws Exception {
        // ensure the slot is deleted for each test
        try (PostgresConnection conn = TestHelper.create()) {
            conn.dropReplicationSlot(ReplicationConnection.Builder.DEFAULT_SLOT_NAME);
        }
        TestHelper.dropAllSchemas();
        TestHelper.executeDDL("init_pgvector.ddl");
        TestHelper.execute(
                "CREATE TABLE pgvector.table_vector (pk SERIAL, f_vector pgvector.vector(3), f_halfvec pgvector.halfvec(3), f_sparsevec pgvector.sparsevec(3000), f_vector_raw pgvector.vector, PRIMARY KEY(pk));",
                "INSERT INTO pgvector.table_vector (f_vector, f_halfvec, f_sparsevec, f_vector_raw) VALUES ('[1,2,3]', '[101,102,103]', '{1: 201, 9: 209}/3000', '[7,8,9]');");

        // Re-initialize the connector framework AFTER database cleanup to ensure clean state
        initializeConnectorTestFramework();
    }

    @Test
    void shouldSnapshotAndStreamData() throws Exception {
        // Testing.Print.enable();

        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .build());
        assertConnectorIsRunning();

        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO pgvector.table_vector (f_vector, f_halfvec, f_sparsevec) VALUES ('[10,20,30]', '[110,120,130]', '{1: 301, 9: 309}/3000');");

        var actualRecords = consumeRecordsByTopic(2);
        var recs = actualRecords.recordsForTopic("test_server.pgvector.table_vector");
        Assertions.assertThat(recs).hasSize(2);

        var rec = ((Struct) recs.get(0).value());
        Assertions.assertThat(rec.schema().field("after").schema().field("f_vector").schema().name()).isEqualTo("io.debezium.data.DoubleVector");
        Assertions.assertThat(rec.schema().field("after").schema().field("f_halfvec").schema().name()).isEqualTo("io.debezium.data.FloatVector");
        Assertions.assertThat(rec.schema().field("after").schema().field("f_sparsevec").schema().name()).isEqualTo("io.debezium.data.SparseDoubleVector");
        Assertions.assertThat(rec.getStruct("after").getArray("f_vector")).isEqualTo(List.of(1.0, 2.0, 3.0));
        Assertions.assertThat(rec.getStruct("after").getArray("f_halfvec")).isEqualTo(List.of(101.0f, 102.0f, 103.0f));
        Assertions.assertThat(rec.getStruct("after").getStruct("f_sparsevec").getInt16("dimensions")).isEqualTo((short) 3000);
        Assertions.assertThat(rec.getStruct("after").getStruct("f_sparsevec").getMap("vector")).isEqualTo(Map.of((short) 1, 201.0, (short) 9, 209.0));

        rec = ((Struct) recs.get(1).value());
        Assertions.assertThat(rec.schema().field("after").schema().field("f_vector").schema().name()).isEqualTo("io.debezium.data.DoubleVector");
        Assertions.assertThat(rec.schema().field("after").schema().field("f_halfvec").schema().name()).isEqualTo("io.debezium.data.FloatVector");
        Assertions.assertThat(rec.schema().field("after").schema().field("f_sparsevec").schema().name()).isEqualTo("io.debezium.data.SparseDoubleVector");
        Assertions.assertThat(rec.getStruct("after").getArray("f_vector")).isEqualTo(List.of(10.0, 20.0, 30.0));
        Assertions.assertThat(rec.getStruct("after").getArray("f_halfvec")).isEqualTo(List.of(110.0f, 120.0f, 130.0f));
        Assertions.assertThat(rec.getStruct("after").getStruct("f_sparsevec").getInt16("dimensions")).isEqualTo((short) 3000);
        Assertions.assertThat(rec.getStruct("after").getStruct("f_sparsevec").getMap("vector")).isEqualTo(Map.of((short) 1, 301.0, (short) 9, 309.0));
    }

    @Test
    @FixFor("debezium/dbz#2220")
    void shouldPropagateVectorDimensions() throws Exception {
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.INITIAL)
                .with(RelationalDatabaseConnectorConfig.PROPAGATE_COLUMN_SOURCE_TYPE, ".*")
                .build());
        assertConnectorIsRunning();

        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO pgvector.table_vector (f_vector, f_halfvec, f_sparsevec) VALUES ('[10,20,30]', '[110,120,130]', '{1: 301, 9: 309}/3000');");

        var actualRecords = consumeRecordsByTopic(2);
        var recs = actualRecords.recordsForTopic("test_server.pgvector.table_vector");
        Assertions.assertThat(recs).hasSize(2);

        // The first record is the snapshot read, the second is the streamed insert. Both paths must
        // propagate the real pgvector dimension instead of Integer.MAX_VALUE (dbz#2220).
        for (var record : recs) {
            var after = ((Struct) record.value()).schema().field("after").schema();
            assertPropagatedLength(after, "f_vector", "3");
            assertPropagatedLength(after, "f_halfvec", "3");
            assertPropagatedLength(after, "f_sparsevec", "3000");
            // A bare vector has no declared dimension, so no length must be propagated (rather than
            // the bogus Integer.MAX_VALUE).
            assertNoPropagatedLength(after, "f_vector_raw");
        }
    }

    private static void assertPropagatedLength(Schema afterSchema, String field, String expectedLength) {
        var parameters = afterSchema.field(field).schema().parameters();
        Assertions.assertThat(parameters).as("propagated parameters for %s", field).isNotNull();
        Assertions.assertThat(parameters.get("__debezium.source.column.length"))
                .as("propagated dimension for %s", field)
                .isEqualTo(expectedLength);
        Assertions.assertThat(parameters.get("__debezium.source.column.scale"))
                .as("propagated scale for %s", field)
                .isEqualTo("0");
    }

    private static void assertNoPropagatedLength(Schema afterSchema, String field) {
        var parameters = afterSchema.field(field).schema().parameters();
        if (parameters != null) {
            Assertions.assertThat(parameters.get("__debezium.source.column.length"))
                    .as("no dimension should be propagated for a bare vector column %s", field)
                    .isNull();
        }
    }

    @Test
    void shouldStreamData() throws Exception {
        // Testing.Print.enable();
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .build());
        assertConnectorIsRunning();

        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);
        TestHelper.execute(
                "DROP TABLE IF EXISTS pgvector.table_vector_str;",
                "CREATE TABLE pgvector.table_vector_str (pk SERIAL, f_vector pgvector.vector(3), f_halfvec pgvector.halfvec(3), f_sparsevec pgvector.sparsevec(3000), PRIMARY KEY(pk));",
                "INSERT INTO pgvector.table_vector_str (f_vector, f_halfvec, f_sparsevec) VALUES ('[1,2,3]', '[101,102,103]', '{1: 201, 9: 209}/3000');");

        var actualRecords = consumeRecordsByTopic(1);
        var recs = actualRecords.recordsForTopic("test_server.pgvector.table_vector_str");
        Assertions.assertThat(recs).hasSize(1);

        var rec = ((Struct) recs.get(0).value());
        Assertions.assertThat(rec.schema().field("after").schema().field("f_vector").schema().name()).isEqualTo("io.debezium.data.DoubleVector");
        Assertions.assertThat(rec.getStruct("after").getArray("f_vector")).isEqualTo(List.of(1.0, 2.0, 3.0));
    }

    @Test
    @FixFor("debezium/dbz#3368")
    void shouldEmitArrayPlaceholderForUnchangedToastedVectors() throws Exception {
        TestHelper.execute(
                "CREATE TABLE pgvector.table_vector_toast (pk SERIAL, not_toast integer, f_vector pgvector.vector(1024) NOT NULL,"
                        // pgvector types use external storage, so values this large are stored out of line
                        + " f_halfvec pgvector.halfvec(2000) NOT NULL, PRIMARY KEY(pk));");

        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "pgvector.table_vector_toast")
                .with(CommonConnectorConfig.EVENT_CONVERTING_FAILURE_HANDLING_MODE, "fail")
                .build());
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO pgvector.table_vector_toast (not_toast, f_vector, f_halfvec)"
                + " SELECT 10, (SELECT array_agg(g::real) FROM generate_series(1, 1024) g)::pgvector.vector(1024),"
                + " (SELECT array_agg(g::real) FROM generate_series(1, 2000) g)::pgvector.halfvec(2000);");
        TestHelper.execute("UPDATE pgvector.table_vector_toast SET not_toast = 2;");

        var recs = consumeRecordsByTopic(2).recordsForTopic("test_server.pgvector.table_vector_toast");
        Assertions.assertThat(recs).hasSize(2);

        var inserted = ((Struct) recs.get(0).value()).getStruct("after");
        Assertions.assertThat(inserted.getArray("f_vector")).hasSize(1024);
        Assertions.assertThat(inserted.getArray("f_halfvec")).hasSize(2000);

        var updateRecord = (Struct) recs.get(1).value();
        Assertions.assertThat(updateRecord.getStruct("before")).isNull();
        Assertions.assertThat(updateRecord.schema().field("after").schema().field("f_vector").schema().name()).isEqualTo("io.debezium.data.DoubleVector");
        Assertions.assertThat(updateRecord.schema().field("after").schema().field("f_halfvec").schema().name()).isEqualTo("io.debezium.data.FloatVector");
        var updated = updateRecord.getStruct("after");
        Assertions.assertThat(updated.getInt32("not_toast")).isEqualTo(2);
        Assertions.assertThat(updated.getArray("f_vector")).isEqualTo(DecoderDifferences.toastedValueDoublePlaceholder());
        Assertions.assertThat(updated.getArray("f_halfvec")).isEqualTo(DecoderDifferences.toastedValueFloatPlaceholder());
        assertConnectorIsRunning();
    }

    @Test
    @FixFor("debezium/dbz#3368")
    void shouldHandleUnchangedToastedSparseVectorAsConversionFailure() throws Exception {
        TestHelper.execute(
                "CREATE TABLE pgvector.table_sparsevec_toast (pk SERIAL, not_toast integer, f_sparsevec pgvector.sparsevec(30000), PRIMARY KEY(pk));");

        // the explicit conversion error is handled by the default failure handling mode (warn), so the nullable column arrives as null
        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "pgvector.table_sparsevec_toast")
                .build());
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO pgvector.table_sparsevec_toast (not_toast, f_sparsevec)"
                + " SELECT 10, ('{' || string_agg(g || ':' || g, ',') || '}/30000')::pgvector.sparsevec FROM generate_series(1, 1000) g;");
        TestHelper.execute("UPDATE pgvector.table_sparsevec_toast SET not_toast = 2;");

        var recs = consumeRecordsByTopic(2).recordsForTopic("test_server.pgvector.table_sparsevec_toast");
        Assertions.assertThat(recs).hasSize(2);
        Assertions.assertThat(((Struct) recs.get(0).value()).getStruct("after").getStruct("f_sparsevec").getMap("vector")).hasSize(1000);

        var updated = ((Struct) recs.get(1).value()).getStruct("after");
        Assertions.assertThat(updated.getInt32("not_toast")).isEqualTo(2);
        Assertions.assertThat(updated.getStruct("f_sparsevec")).isNull();
        assertConnectorIsRunning();
    }

    @Test
    @FixFor("debezium/dbz#3368")
    void shouldReselectUnchangedToastedVectors() throws Exception {
        TestHelper.execute(
                "CREATE TABLE pgvector.table_vector_reselect (pk SERIAL, not_toast integer, f_vector pgvector.vector(1024) NOT NULL,"
                        + " f_halfvec pgvector.halfvec(2000) NOT NULL, PRIMARY KEY(pk));");

        start(PostgresConnector.class, TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.TABLE_INCLUDE_LIST, "pgvector.table_vector_reselect")
                .with(PostgresConnectorConfig.CUSTOM_POST_PROCESSORS, "reselector")
                .with("post.processors.reselector.type", ReselectColumnsPostProcessor.class.getName())
                .build());
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO pgvector.table_vector_reselect (not_toast, f_vector, f_halfvec)"
                + " SELECT 10, (SELECT array_agg(g::real) FROM generate_series(1, 1024) g)::pgvector.vector(1024),"
                + " (SELECT array_agg(g::real) FROM generate_series(1, 2000) g)::pgvector.halfvec(2000);");
        TestHelper.execute("UPDATE pgvector.table_vector_reselect SET not_toast = 2;");

        var recs = consumeRecordsByTopic(2).recordsForTopic("test_server.pgvector.table_vector_reselect");
        Assertions.assertThat(recs).hasSize(2);

        // the post processor recognizes the placeholder and replaces it with the value read from the table
        var updated = ((Struct) recs.get(1).value()).getStruct("after");
        Assertions.assertThat(updated.getInt32("not_toast")).isEqualTo(2);
        Assertions.assertThat(updated.getArray("f_vector")).hasSize(1024).startsWith(1.0, 2.0, 3.0);
        Assertions.assertThat(updated.getArray("f_halfvec")).hasSize(2000).startsWith(1.0f, 2.0f, 3.0f);
    }
}
