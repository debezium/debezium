/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.jdbc.offset;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.spi.storage.DefaultOffsetStorageReader;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;
import io.debezium.spi.storage.TransactionalOffsetStore;
import io.debezium.storage.jdbc.RetriableConnection;

/**
 * Implementation of OffsetStore that saves data to database table.
 * <p>
 * The offsets can also be written in the transaction of a commit participant that uses a {@link Connection} to the same database.
 * The store then reads only the offsets of the committed transactions, since it reads the table at start and keeps the committed
 * offsets in memory.
 */
public class JdbcOffsetBackingStore implements TransactionalOffsetStore<Connection> {

    private static final Logger LOGGER = LoggerFactory.getLogger(JdbcOffsetBackingStore.class);

    private JdbcOffsetBackingStoreConfig config;

    protected ConcurrentHashMap<String, String> data = new ConcurrentHashMap<>();
    protected ExecutorService executor;
    private final AtomicInteger recordInsertSeq = new AtomicInteger(0);
    private RetriableConnection conn;

    public JdbcOffsetBackingStore() {
    }

    public String fromByteBuffer(ByteBuffer data) {
        return (data != null) ? String.valueOf(StandardCharsets.UTF_8.decode(data.asReadOnlyBuffer())) : null;
    }

    public ByteBuffer toByteBuffer(String data) {
        return (data != null) ? ByteBuffer.wrap(data.getBytes(StandardCharsets.UTF_8)) : null;
    }

    @Override
    public void configure(Configuration config) {
        try {
            this.config = new JdbcOffsetBackingStoreConfig(config);

            conn = new RetriableConnection(this.config.getJdbcUrl(), this.config.getUser(), this.config.getPassword(),
                    this.config.getWaitRetryDelay(), this.config.getMaxRetryCount());
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to connect JDBC offset backing store: " + config, e);
        }
    }

    @Override
    public synchronized void start() {
        executor = Executors.newFixedThreadPool(1, r -> {
            Thread t = new Thread(r, JdbcOffsetBackingStore.class.getSimpleName());
            t.setDaemon(false);
            return t;
        });

        LOGGER.info("Starting JdbcOffsetBackingStore db '{}'", config.getJdbcUrl());
        try {
            initializeTable();
        }
        catch (SQLException e) {

            throw new IllegalStateException("Failed to create JDBC offset table: " + config.getJdbcUrl(), e);
        }
        load();
    }

    private void initializeTable() throws SQLException {
        conn.executeWithRetry(conn -> {
            DatabaseMetaData dbMeta = conn.getMetaData();
            try (ResultSet tableExists = dbMeta.getTables(null, null, config.getTableName(), null)) {
                if (tableExists.next()) {
                    return;
                }
            }
            LOGGER.info("Creating table {} to store offset", config.getTableName());
            try (var ps = conn.prepareStatement(config.getTableCreate())) {
                ps.execute();
            }
            conn.commit();
        }, "checking / creating table", false);
    }

    protected void save() {
        LOGGER.debug("Saving data to state table...");
        try {
            conn.executeWithRetry((conn) -> {
                write(conn, data);
                conn.commit();
            }, "Saving offset", true);
        }
        catch (SQLException e) {
            throw new DebeziumException(e);
        }
    }

    /**
     * Replaces the rows of the offset table with the given offsets. It does not commit the connection.
     */
    private void write(Connection conn, Map<String, String> offsets) throws SQLException {
        try (PreparedStatement sqlDelete = conn.prepareStatement(config.getTableDelete())) {
            sqlDelete.executeUpdate();
            for (Map.Entry<String, String> mapEntry : offsets.entrySet()) {
                Timestamp currentTs = new Timestamp(System.currentTimeMillis());
                String key = (mapEntry.getKey() != null) ? mapEntry.getKey() : null;
                String value = (mapEntry.getValue() != null) ? mapEntry.getValue() : null;
                // Execute a query
                try (PreparedStatement sql = conn.prepareStatement(config.getTableInsert())) {
                    sql.setString(1, UUID.randomUUID().toString());
                    sql.setString(2, key);
                    sql.setString(3, value);
                    sql.setTimestamp(4, currentTs);
                    sql.setInt(5, recordInsertSeq.incrementAndGet());
                    sql.executeUpdate();
                }
            }
        }
    }

    /**
     * Writes the offsets of a flush, with the committed offsets, in the transaction of a commit participant. The transaction is not
     * committed here, and the committed offsets stay as they were until {@link #applyCommitted(Map)}.
     * <p>
     * It does not retry on failure: a rollback of the transaction would also undo the data of the participant, so the caller aborts
     * the transaction instead.
     */
    void writeInTransaction(Connection transaction, Map<String, String> offsets) throws SQLException {
        final Map<String, String> all = new HashMap<>(data);
        all.putAll(offsets);
        write(transaction, all);
    }

    /**
     * Makes the offsets of a flush visible to {@link #get(Collection)}, once their transaction is committed.
     */
    void applyCommitted(Map<String, String> offsets) {
        data.putAll(offsets);
    }

    private void load() {
        try {
            ConcurrentHashMap<String, String> tmpData = new ConcurrentHashMap<>();
            conn.executeWithRetry(conn -> {
                try (
                        Statement stmt = conn.createStatement();
                        ResultSet rs = stmt.executeQuery(config.getTableSelect())) {
                    while (rs.next()) {
                        String key = rs.getString("offset_key");
                        String val = rs.getString("offset_val");
                        tmpData.put(key, val);
                    }
                }
                data = tmpData;
                // The commit will release the lock of the debezium_offset_storage table
                conn.commit();
            }, "loading offset data", false);
        }
        catch (SQLException e) {
            throw new DebeziumException("Failed recover records from database: " + config.getJdbcUrl(), e);
        }
    }

    private void stopExecutor() {
        if (executor != null) {
            executor.shutdown();
            // Best effort wait for any get() and set() tasks (and caller's callbacks) to complete.
            try {
                executor.awaitTermination(30, TimeUnit.SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (!executor.shutdownNow().isEmpty()) {
                throw new DebeziumException("Failed to stop JdbcOffsetBackingStore. Exiting without cleanly " +
                        "shutting down pending tasks and/or callbacks.");
            }
            executor = null;
        }
    }

    @Override
    public synchronized void stop() {
        stopExecutor();
        try {
            if (conn != null) {
                conn.close();
            }
        }
        catch (SQLException e) {
            LOGGER.error("Exception while stopping JdbcOffsetBackingStore", e);
        }
        LOGGER.info("Stopped JdbcOffsetBackingStore");
    }

    @Override
    public Future<Void> set(final Map<ByteBuffer, ByteBuffer> values,
                            final OffsetStore.Callback<Void> callback) {
        return executor.submit(new Callable<>() {
            @Override
            public Void call() {
                for (Map.Entry<ByteBuffer, ByteBuffer> entry : values.entrySet()) {
                    if (entry.getKey() == null) {
                        continue;
                    }
                    data.put(fromByteBuffer(entry.getKey()), fromByteBuffer(entry.getValue()));
                }
                save();
                if (callback != null) {
                    callback.onCompletion(null, null);
                }
                return null;
            }
        });
    }

    @Override
    public Future<Map<ByteBuffer, ByteBuffer>> get(final Collection<ByteBuffer> keys) {
        return executor.submit(new Callable<Map<ByteBuffer, ByteBuffer>>() {
            @Override
            public Map<ByteBuffer, ByteBuffer> call() {
                Map<ByteBuffer, ByteBuffer> result = new HashMap<>();
                for (ByteBuffer key : keys) {
                    result.put(key, toByteBuffer(data.get(fromByteBuffer(key))));
                }
                return result;
            }
        });
    }

    @Override
    public OffsetStorageReader createReader(String namespace) {
        return new DefaultOffsetStorageReader(this, namespace);
    }

    @Override
    public Class<Connection> transactionType() {
        return Connection.class;
    }

    @Override
    public TransactionalOffsetStorageWriter<Connection> createWriter(String namespace) {
        return new JdbcOffsetStorageWriter(this, namespace);
    }
}
