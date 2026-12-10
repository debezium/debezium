/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;
import io.debezium.spi.storage.TransactionalOffsetStore;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore;

/**
 * The JDBC offset store writing the offsets in the transaction of a commit participant that uses a {@link Connection} to the same
 * database, as a JDBC sink would. The participant also writes a data row in that transaction, so that the data and the offsets are
 * checked together.
 */
public class JdbcOffsetBackingStoreTransactionTest {

    private static final String ENGINE = "engine";
    private static final Map<String, String> PARTITION = Map.of("server", "inventory");

    private File dbFile;
    private String url;
    private final List<JdbcOffsetBackingStore> stores = new ArrayList<>();
    private final List<Connection> connections = new ArrayList<>();

    @BeforeEach
    void createDatabase() throws IOException, SQLException {
        dbFile = File.createTempFile("test-txn-", ".db");
        url = "jdbc:sqlite:" + dbFile.getAbsolutePath();
        try (Connection setup = DriverManager.getConnection(url); Statement statement = setup.createStatement()) {
            statement.execute("CREATE TABLE sink_rows (id INTEGER PRIMARY KEY)");
        }
    }

    @AfterEach
    void close() throws SQLException {
        for (Connection connection : connections) {
            if (!connection.isClosed()) {
                connection.rollback();
                connection.close();
            }
        }
        stores.forEach(JdbcOffsetBackingStore::stop);
        dbFile.delete();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void readsTheOffsetsOfATransactionOnlyAfterTheParticipantCommitsIt() throws Exception {
        final JdbcOffsetBackingStore store = startStore();
        final TransactionalOffsetStorageWriter<Connection> writer = store.createWriter(ENGINE);
        final Connection participant = participant();

        writer.offset(PARTITION, Map.of("lsn", 1L));
        insertSinkRow(participant, 1);
        flushInTransaction(writer, participant);

        // Neither the store nor a store that starts now sees the offsets before the commit, nor does any other connection see the row.
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isNull();
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isNull();
        assertThat(countSinkRows()).isZero();

        participant.commit();
        writer.flushCommitted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
        assertThat(countSinkRows()).isEqualTo(1);
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void rollsBackTheOffsetsAndTheDataAndWritesTheOffsetsOfTheFlushAgainWithTheNewerOnes() throws Exception {
        final JdbcOffsetBackingStore store = startStore();
        final TransactionalOffsetStorageWriter<Connection> writer = store.createWriter(ENGINE);
        final Connection aborted = participant();

        writer.offset(PARTITION, Map.of("lsn", 1L));
        insertSinkRow(aborted, 1);
        flushInTransaction(writer, aborted);
        // An offset marked while the flush is in the transaction is newer than the one of the flush, so it wins.
        writer.offset(PARTITION, Map.of("lsn", 2L));
        aborted.rollback();
        writer.flushAborted();

        assertThat(store.createReader(ENGINE).offset(PARTITION)).isNull();
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isNull();
        assertThat(countSinkRows()).isZero();

        final Connection participant = participant();
        insertSinkRow(participant, 2);
        flushInTransaction(writer, participant);
        participant.commit();
        writer.flushCommitted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
        assertThat(countSinkRows()).isEqualTo(1);
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void givesTheOffsetsOfAnAbortedTransactionBackToTheNextFlush() throws Exception {
        final JdbcOffsetBackingStore store = startStore();
        final TransactionalOffsetStorageWriter<Connection> writer = store.createWriter(ENGINE);
        final Connection aborted = participant();

        writer.offset(PARTITION, Map.of("lsn", 1L));
        flushInTransaction(writer, aborted);
        aborted.rollback();
        writer.flushAborted();

        // No new offset is marked, so the next flush must write the ones given back.
        final Connection participant = participant();
        assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
        writer.doFlush(participant);
        participant.commit();
        writer.flushCommitted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void failsTheFlushWithAConnectionOfAnotherDatabaseAndKeepsTheCommittedOffsets() throws Exception {
        final JdbcOffsetBackingStore store = startStore();
        final TransactionalOffsetStorageWriter<Connection> writer = store.createWriter(ENGINE);

        // The connection belongs to a database without the offset table, so the write fails instead of storing the offsets elsewhere.
        final File otherFile = File.createTempFile("test-other-", ".db");
        try (Connection other = DriverManager.getConnection("jdbc:sqlite:" + otherFile.getAbsolutePath())) {
            other.setAutoCommit(false);
            writer.offset(PARTITION, Map.of("lsn", 1L));
            assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> writer.doFlush(other)).isInstanceOf(Exception.class);
            other.rollback();
            writer.flushAborted();
        }
        finally {
            otherFile.delete();
        }
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isNull();

        final Connection participant = participant();
        flushInTransaction(writer, participant);
        participant.commit();
        writer.flushCommitted();
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void writesTheOffsetsOutsideATransactionAsBefore() throws Exception {
        final JdbcOffsetBackingStore store = startStore();
        assertThat(store).isInstanceOf(TransactionalOffsetStore.class);
        assertThat(store.transactionType()).isEqualTo(Connection.class);

        final TransactionalOffsetStorageWriter<Connection> writer = store.createWriter(ENGINE);
        writer.offset(PARTITION, Map.of("lsn", 7L));
        assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
        writer.doFlush((OffsetStore.Callback<Void>) (error, result) -> {
        }).get(10, TimeUnit.SECONDS);

        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 7L));
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 7L));
    }

    private static void flushInTransaction(TransactionalOffsetStorageWriter<Connection> writer, Connection transaction) throws Exception {
        assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
        writer.doFlush(transaction);
    }

    private JdbcOffsetBackingStore startStore() {
        final Map<String, String> props = new HashMap<>();
        props.put("offset.storage.jdbc.url", url);
        props.put("offset.storage.jdbc.user", "user");
        props.put("offset.storage.jdbc.password", "pass");
        final JdbcOffsetBackingStore store = new JdbcOffsetBackingStore();
        store.configure(Configuration.from(props));
        store.start();
        stores.add(store);
        return store;
    }

    private Connection participant() throws SQLException {
        final Connection connection = DriverManager.getConnection(url);
        connection.setAutoCommit(false);
        connections.add(connection);
        return connection;
    }

    private static void insertSinkRow(Connection connection, int id) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate("INSERT INTO sink_rows (id) VALUES (" + id + ")");
        }
    }

    private int countSinkRows() throws SQLException {
        try (Connection reader = DriverManager.getConnection(url);
                Statement statement = reader.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM sink_rows")) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
