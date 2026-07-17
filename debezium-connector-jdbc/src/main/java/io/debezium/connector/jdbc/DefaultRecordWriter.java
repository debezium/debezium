/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.hibernate.JDBCException;
import org.hibernate.SharedSessionContract;
import org.hibernate.Transaction;
import org.hibernate.exception.LockAcquisitionException;
import org.hibernate.jdbc.Work;
import org.hibernate.query.NativeQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.jdbc.dialect.DatabaseDialect;
import io.debezium.connector.jdbc.field.JdbcFieldDescriptor;
import io.debezium.connector.jdbc.relational.TableDescriptor;
import io.debezium.metadata.CollectionId;
import io.debezium.sink.batch.Batch;
import io.debezium.sink.batch.BatchRecord;
import io.debezium.sink.field.FieldDescriptor;
import io.debezium.sink.spi.SinkProgressListener;
import io.debezium.sink.valuebinding.ValueBindDescriptor;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;
import io.debezium.util.Stopwatch;

/**
 * Abstract base class for RecordWriter implementations.
 * Provides common functionality for binding values to queries.
 *
 * @author Gaurav Miglani
 * @author rk3rn3r
 */
public class DefaultRecordWriter implements RecordWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultRecordWriter.class);

    private final SharedSessionContract session;
    private final QueryBinderResolver queryBinderResolver;
    private final JdbcSinkConnectorConfig config;
    private final DatabaseDialect dialect;
    private final int flushMaxRetries;
    private final Duration flushRetryDelay;
    private final SinkProgressListener progressListener;
    private final Map<CollectionId, TableDescriptor> tablesRegistry = new LinkedHashMap<>();

    protected DefaultRecordWriter(SharedSessionContract session, QueryBinderResolver queryBinderResolver,
                                  JdbcSinkConnectorConfig config, DatabaseDialect dialect, SinkProgressListener progressListener) {
        this.session = session;
        this.queryBinderResolver = queryBinderResolver;
        this.config = config;
        this.dialect = dialect;
        this.flushMaxRetries = config.getFlushMaxRetries();
        this.flushRetryDelay = Duration.of(config.getFlushRetryDelayMs(), ChronoUnit.MILLIS);
        this.progressListener = progressListener;
    }

    protected SharedSessionContract getSession() {
        return session;
    }

    protected QueryBinderResolver getQueryBinderResolver() {
        return queryBinderResolver;
    }

    protected JdbcSinkConnectorConfig getConfig() {
        return config;
    }

    protected DatabaseDialect getDialect() {
        return dialect;
    }

    protected SinkProgressListener progressListener() {
        return progressListener;
    }

    /**
     * Bind key field values to the query for a single record.
     */
    protected int bindKeyValuesToQuery(JdbcSinkRecord record, QueryBinder query, int index) {
        final Struct keySource = record.filteredKey();
        if (keySource != null) {
            index = bindFieldValuesToQuery(record, query, index, keySource, record.keyFieldNames());
        }
        return index;
    }

    /**
     * Bind key field values to the query for a single record with access to the target table.
     */
    protected int bindKeyValuesToQuery(TableDescriptor table, JdbcSinkRecord record, QueryBinder query, int index) {
        final Struct keySource = record.filteredKey();
        if (keySource != null) {
            index = bindFieldValuesToQuery(table, record, query, index, keySource, record.keyFieldNames());
        }
        return index;
    }

    /**
     * Bind non-key field values to the query for a single record.
     */
    protected int bindNonKeyValuesToQuery(JdbcSinkRecord record, QueryBinder query, int index) {
        return bindFieldValuesToQuery(record, query, index, record.getPayload(), record.nonKeyFieldNames());
    }

    /**
     * Bind non-key field values to the query for a single record with access to the target table.
     */
    protected int bindNonKeyValuesToQuery(TableDescriptor table, JdbcSinkRecord record, QueryBinder query, int index) {
        return bindFieldValuesToQuery(table, record, query, index, record.getPayload(), record.nonKeyFieldNames());
    }

    /**
     * Bind field values to the query for a single record.
     */
    protected int bindFieldValuesToQuery(JdbcSinkRecord record, QueryBinder query, int index, Struct source, Set<String> fieldNames) {
        for (String fieldName : fieldNames) {
            final JdbcFieldDescriptor field = record.jdbcFields().get(fieldName);

            Object value;
            if (field.getSchema().isOptional()) {
                value = source.getWithoutDefault(fieldName);
            }
            else {
                value = source.get(fieldName);
            }
            List<ValueBindDescriptor> boundValues = dialect.bindValue(field, index, value);

            boundValues.forEach(query::bind);
            index += boundValues.size();
        }

        return index;
    }

    /**
     * Bind field values to the query for a single record with access to the target table.
     */
    protected int bindFieldValuesToQuery(TableDescriptor table, JdbcSinkRecord record, QueryBinder query, int index, Struct source, Set<String> fieldNames) {
        for (String fieldName : fieldNames) {
            final JdbcFieldDescriptor field = record.jdbcFields().get(fieldName);
            final var column = dialect.resolveColumn(table, field);

            Object value;
            if (field.getSchema().isOptional()) {
                value = source.getWithoutDefault(fieldName);
            }
            else {
                value = source.get(fieldName);
            }
            List<ValueBindDescriptor> boundValues = dialect.bindValue(field, column, index, value);

            boundValues.forEach(query::bind);
            index += boundValues.size();
        }
        return index;
    }

    private TableDescriptor readTable(CollectionId collectionId) {
        return session.doReturningWork((connection) -> dialect.readTable(connection, collectionId));
    }

    private TableDescriptor createTable(CollectionId collectionId, JdbcSinkRecord record) throws SQLException {
        LOGGER.debug("Attempting to create table '{}'.", collectionId.toFullIdentiferString());

        if (!config.getSchemaEvolutionMode().isSchemaEvolutionEnabled()) {
            LOGGER.warn("Table '{}' cannot be created because schema evolution is disabled.", collectionId.toFullIdentiferString());
            throw new SQLException("Cannot create table " + collectionId.toFullIdentiferString() + " because schema evolution is disabled");
        }

        Transaction transaction = session.beginTransaction();
        try {
            final String createSql = dialect.getCreateTableStatement(record, collectionId);
            LOGGER.trace("SQL: {}", createSql);
            session.createNativeQuery(createSql, Object.class).executeUpdate();
            transaction.commit();
        }
        catch (Exception e) {
            transaction.rollback();
            throw e;
        }
        progressListener().tableCreated();

        return readTableWithLockConflictRetries(collectionId);
    }

    private boolean hasTable(CollectionId collectionId) {
        return this.executeWithRetries("check for existence of table",
                () -> session.doReturningWork((connection) -> dialect.tableExists(connection, collectionId)));
    }

    private TableDescriptor readTableWithLockConflictRetries(CollectionId collectionId) throws SQLException {
        return executeWithLockConflictRetries("read table '" + collectionId.toFullIdentiferString() + "'", () -> readTable(collectionId));
    }

    private TableDescriptor alterTableIfNeeded(CollectionId collectionId, JdbcSinkRecord record) throws SQLException {
        // A concurrent task altering the same table can make the database pick either the metadata read or the
        // ALTER as a deadlock victim, so the whole check is repeated and re-evaluates the current table state.
        return executeWithLockConflictRetries("alter table '" + collectionId.toFullIdentiferString() + "'",
                () -> alterTableIfNeeded(collectionId, record, true));
    }

    private TableDescriptor alterTableIfNeeded(CollectionId collectionId, JdbcSinkRecord record, boolean retryOnFailure) throws SQLException {
        if (!hasTable(collectionId)) {
            LOGGER.error("Table '{}' does not exist and cannot be altered.", collectionId.toFullIdentiferString());
            throw new SQLException("Could not find table: " + collectionId.toFullIdentiferString());
        }

        final TableDescriptor table = readTable(collectionId);

        // Delegating to dialect to deal with database case sensitivity.
        Set<String> missingFields = dialect.resolveMissingFields(record, table);
        if (missingFields.isEmpty()) {
            // There are no missing fields, simply return
            // todo: should we check column type changes or default value changes?
            return table;
        }

        LOGGER.debug("The follow fields are missing in the table: {}", missingFields);
        for (String missingFieldName : missingFields) {
            final FieldDescriptor fieldDescriptor = record.allFields().get(missingFieldName);
            if (!fieldDescriptor.getSchema().isOptional() && fieldDescriptor.getSchema().defaultValue() == null) {
                throw new SQLException(String.format(
                        "Cannot ALTER table '%s' because field '%s' is not optional but has no default value",
                        collectionId.toFullIdentiferString(), fieldDescriptor.getName()));
            }
        }

        if (!config.getSchemaEvolutionMode().isSchemaEvolutionEnabled()) {
            LOGGER.warn("Table '{}' cannot be altered because schema evolution is disabled.", collectionId.toFullIdentiferString());
            throw new SQLException("Cannot alter table " + collectionId.toFullIdentiferString() + " because schema evolution is disabled");
        }

        Transaction transaction = session.beginTransaction();
        try {
            LOGGER.debug("Attempting to alter table '{}'.", collectionId.toFullIdentiferString());
            final String alterSql = dialect.getAlterTableStatement(table, record, missingFields);
            LOGGER.trace("SQL: {}", alterSql);
            session.createNativeQuery(alterSql, Object.class).executeUpdate();
            transaction.commit();
        }
        catch (Exception alterFailure) {
            transaction.rollback();
            if (!retryOnFailure) {
                throw alterFailure;
            }
            final TableDescriptor recheckedTable;
            try {
                recheckedTable = readTable(collectionId);
            }
            catch (Exception readFailure) {
                readFailure.addSuppressed(alterFailure);
                throw readFailure;
            }
            LOGGER.warn("Alter of table '{}' failed, rechecking schema before failing", collectionId.toFullIdentiferString());
            if (dialect.resolveMissingFields(record, recheckedTable).isEmpty()) {
                LOGGER.info("ALTER failed for '{}' but all required columns are now present, likely added by a concurrent task.",
                        collectionId.toFullIdentiferString());
                return recheckedTable;
            }
            if (isLockConflict(alterFailure) || isRetriable(alterFailure)) {
                // A lock conflict means a concurrent task is likely still altering the table, so an immediate
                // re-ALTER would race with it and could fail because the column now exists, hiding the lock
                // conflict. Let the lock conflict retries wait and re-evaluate the table state instead.
                throw alterFailure;
            }
            try {
                return alterTableIfNeeded(collectionId, record, false);
            }
            catch (Exception retryFailure) {
                retryFailure.addSuppressed(alterFailure);
                throw retryFailure;
            }
        }
        progressListener().tableAltered();

        return readTable(collectionId);
    }

    public TableDescriptor checkAndApplyTableChangesIfNeeded(CollectionId collectionId, JdbcSinkRecord record) throws SQLException {
        if (!hasTable(collectionId)) {
            // Table does not exist, lets attempt to create it.
            try {
                return createTable(collectionId, record);
            }
            catch (SQLException | JDBCException ce) {
                // It's possible the table may have been created in the interim, so try to alter.
                LOGGER.warn("Table creation failed for '{}', attempting to alter the table", collectionId.toFullIdentiferString(), ce);
                try {
                    return alterTableIfNeeded(collectionId, record);
                }
                catch (SQLException | JDBCException ae) {
                    // The alter failed, hard stop.
                    LOGGER.error("Failed to alter the table '{}'.", collectionId.toFullIdentiferString(), ae);
                    throw ae;
                }
            }
        }
        else {
            // Table exists, lets attempt to alter it if necessary.
            try {
                return alterTableIfNeeded(collectionId, record);
            }
            catch (SQLException | JDBCException ae) {
                LOGGER.error("Failed to alter the table '{}'.", collectionId.toFullIdentiferString(), ae);
                throw ae;
            }
        }
    }

    private boolean isRetriable(Throwable throwable) {
        return dialect.isCommunicationException(throwable);
    }

    // Retries the callable operation based on the configured retry settings.
    // Wraps any exception into a ConnectException if retries are exhausted or if the exception is not retriable.
    public <T> T executeWithRetries(String description, Callable<T> callable) {
        int retries = 0;
        Exception lastException = null;
        while (retries <= flushMaxRetries) {
            try {
                if (retries > 0) {
                    LOGGER.warn("Retry to {}. Retry {}/{} with delay {} ms",
                            description, retries, flushMaxRetries, flushRetryDelay.toMillis());
                    try {
                        Metronome.parker(flushRetryDelay, Clock.SYSTEM).pause();
                    }
                    catch (InterruptedException e) {
                        throw new ConnectException("Interrupted while waiting to retry " + description, e);
                    }
                }
                return callable.call();
            }
            catch (Exception e) {
                lastException = e;
                if (isRetriable(e)) {
                    retries++;
                }
                else {
                    throw new ConnectException("Failed to " + description, e);
                }
            }
        }
        throw new ConnectException("Exceeded max retries " + flushMaxRetries + " times, failed to " + description, lastException);
    }

    @FunctionalInterface
    private interface SchemaWork<T> {
        T execute() throws SQLException;
    }

    /**
     * Executes a schema resolution step, retrying it when the database aborted it because of a lock conflict,
     * such as a deadlock between a metadata read and a concurrent {@code ALTER TABLE} from another task,
     * or because of any other failure the dialect considers retriable.
     * <p>
     * The number of retries and the delay between them are controlled by {@code flush.max.retries} and
     * {@code flush.retry.delay.ms}. Any failure that is neither a lock conflict nor retriable is rethrown
     * immediately, and the last failure is rethrown unchanged once the retries are exhausted.
     *
     * @param description a description of the step, used in log messages
     * @param work the schema resolution step to execute
     * @param <T> the type of the step's result
     * @return the result of the first successful execution of the step
     * @throws SQLException if the step fails with a checked database error
     */
    private <T> T executeWithLockConflictRetries(String description, SchemaWork<T> work) throws SQLException {
        int retries = 0;
        while (true) {
            try {
                return work.execute();
            }
            catch (SQLException | RuntimeException e) {
                if (!(isLockConflict(e) || isRetriable(e)) || retries >= flushMaxRetries) {
                    throw e;
                }
                retries++;
                LOGGER.warn("Failed to {} because of a lock conflict or retriable error. Retry {}/{} with delay {} ms",
                        description, retries, flushMaxRetries, flushRetryDelay.toMillis());
                try {
                    Metronome.parker(flushRetryDelay, Clock.SYSTEM).pause();
                }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new ConnectException("Interrupted while waiting to retry " + description, ie);
                }
            }
        }
    }

    protected record ResolvedTableRecords(TableDescriptor table, List<JdbcSinkRecord> inserts, List<JdbcSinkRecord> deletes) {
        boolean isEmpty() {
            return inserts.isEmpty() && deletes.isEmpty();
        }
    }

    private TableDescriptor tableFromRecord(BatchRecord batchRecord) {
        var collectionId = batchRecord.collectionId();
        TableDescriptor currentTable;
        JdbcSinkRecord record = (JdbcSinkRecord) batchRecord.record();
        if (!tablesRegistry.containsKey(collectionId)) {
            try {
                if (config.getSchemaEvolutionMode().isSchemaEvolutionEnabled()) {
                    currentTable = checkAndApplyTableChangesIfNeeded(collectionId, record);
                }
                else {
                    if (hasTable(collectionId)) {
                        currentTable = readTableWithLockConflictRetries(collectionId);
                    }
                    else {
                        throw new ConnectException("Table '" + collectionId + "' does not exist and schema evolution is disabled");
                    }
                }
                tablesRegistry.put(collectionId, currentTable);
            }
            catch (SQLException | JDBCException e) {
                throw new ConnectException("Error while checking or applying table changes for collection '" + collectionId + "'", e);
            }
        }
        else {
            currentTable = tablesRegistry.get(collectionId);
        }

        Set<String> missingFields = dialect.resolveMissingFields(record, currentTable);
        if (!missingFields.isEmpty()) {
            if (config.getSchemaEvolutionMode().isSchemaEvolutionEnabled()) {
                try {
                    currentTable = checkAndApplyTableChangesIfNeeded(collectionId, record);
                }
                catch (SQLException | JDBCException e) {
                    throw new ConnectException("Error while checking or applying table changes for collection '" + collectionId + "'", e);
                }
            }
            else {
                try {
                    currentTable = readTableWithLockConflictRetries(collectionId);
                }
                catch (SQLException | JDBCException e) {
                    throw new ConnectException("Error while reading table for collection '" + collectionId + "'", e);
                }
                if (!dialect.resolveMissingFields(record, currentTable).isEmpty()) {
                    throw new ConnectException("Missing fields '" + missingFields + "' in table '" + collectionId + "'");
                }
            }
            tablesRegistry.put(collectionId, currentTable);
        }
        return currentTable;
    }

    protected Map<CollectionId, ResolvedTableRecords> resolveBatchByTable(Batch batch) {
        Map<CollectionId, TableDescriptor> tablesInBatch = new LinkedHashMap<>();
        Map<CollectionId, List<JdbcSinkRecord>> inserts = new LinkedHashMap<>();
        Map<CollectionId, List<JdbcSinkRecord>> deletes = new LinkedHashMap<>();

        for (BatchRecord batchRecord : batch) {
            var record = (JdbcKafkaSinkRecord) batchRecord.record();
            var collectionId = batchRecord.collectionId();

            tablesInBatch.put(collectionId, tableFromRecord(batchRecord));

            if (record.isTruncate()) {
                try {
                    writeTruncate(collectionId);
                }
                catch (SQLException | JDBCException e) {
                    throw new ConnectException("Failed to truncate collection '" + collectionId + "'", e);
                }
            }
            else if (record.isDelete()) {
                deletes.computeIfAbsent(collectionId, k -> new ArrayList<>()).add(record);
            }
            else {
                inserts.computeIfAbsent(collectionId, k -> new ArrayList<>()).add(record);
            }
        }

        Map<CollectionId, ResolvedTableRecords> result = new LinkedHashMap<>();
        for (var entry : tablesInBatch.entrySet()) {
            CollectionId id = entry.getKey();
            result.put(id, new ResolvedTableRecords(
                    entry.getValue(),
                    inserts.getOrDefault(id, List.of()),
                    deletes.getOrDefault(id, List.of())));
        }
        return result;
    }

    public void write(Batch records) {
        Map<CollectionId, ResolvedTableRecords> resolved = resolveBatchByTable(records);

        if (resolved.values().stream().allMatch(ResolvedTableRecords::isEmpty)) {
            return;
        }

        SinkProgressListener progressedListener = progressListener();

        String tableNames = resolved.values().stream()
                .map(r -> r.table().getId().name())
                .distinct()
                .collect(Collectors.joining(", "));
        executeWithRetries("flush records for table(s) '" + tableNames + "'",
                () -> {
                    Stopwatch writeStopwatch = Stopwatch.reusable();
                    writeStopwatch.start();
                    final Transaction transaction = session.beginTransaction();
                    try {
                        session.doWork(conn -> {
                            for (var entry : resolved.values()) {
                                if (!entry.inserts().isEmpty()) {
                                    performTableWrite(conn, entry.table(), entry.inserts());
                                }
                                if (!entry.deletes().isEmpty()) {
                                    performTableWrite(conn, entry.table(), entry.deletes());
                                }
                            }
                        });
                        transaction.commit();
                        for (var entry : resolved.values()) {
                            if (!entry.inserts().isEmpty()) {
                                progressedListener.written(entry.inserts().size());
                            }
                            if (!entry.deletes().isEmpty()) {
                                progressedListener.deleted(entry.deletes().size());
                            }
                        }
                    }
                    catch (Exception e) {
                        transaction.rollback();
                        throw e;
                    }
                    writeStopwatch.stop();
                    LOGGER.trace("[PERF] Total write execution time {}", writeStopwatch.durations());
                    return null;
                });
    }

    @Override
    public void write(TableDescriptor tableDescriptor, List<JdbcSinkRecord> records) {
        Stopwatch writeStopwatch = Stopwatch.reusable();
        writeStopwatch.start();
        SqlStatementInfo statementInfo = getSqlStatementInfo(tableDescriptor, records);
        final Transaction transaction = getSession().beginTransaction();

        try {
            getSession().doWork(processBatch(tableDescriptor, statementInfo, records));
            transaction.commit();
            processMetrics(records, statementInfo);
        }
        catch (Exception e) {
            transaction.rollback();
            throw e;
        }
        writeStopwatch.stop();
        LOGGER.trace("[PERF] Total write execution time {}", writeStopwatch.durations());
    }

    protected void processMetrics(List<JdbcSinkRecord> records, SqlStatementInfo statementInfo) {
        if (statementInfo.isDelete()) {
            progressListener().deleted(records.size());
        }
        else {
            progressListener().written(records.size());
        }
    }

    public void writeTruncate(CollectionId collectionId) throws SQLException {
        final Transaction transaction = session.beginTransaction();
        try {
            var sql = dialect.getTruncateStatement(collectionId);
            LOGGER.trace("SQL: {}", sql);
            final NativeQuery<?> query = session.createNativeQuery(sql, Object.class);

            query.executeUpdate();
            transaction.commit();
            progressListener().truncated();
        }
        catch (Exception e) {
            transaction.rollback();
            throw e;
        }
    }

    /**
     * Write records for a single table to the connection.
     * Resolves the SQL statement and delegates to {@link #performWrite}.
     * Subclasses can override to change the write strategy (e.g., UNNEST).
     */
    protected void performTableWrite(Connection conn, TableDescriptor table, List<JdbcSinkRecord> records) throws SQLException {
        performWrite(conn, table, getSqlStatementInfo(table, records), records);
    }

    private Work processBatch(TableDescriptor table, SqlStatementInfo statementInfo, List<JdbcSinkRecord> records) {
        return conn -> performWrite(conn, table, statementInfo, records);
    }

    protected void performWrite(Connection conn, SqlStatementInfo statementInfo, List<JdbcSinkRecord> records) throws SQLException {
        performWrite(conn, statementInfo, records, this::bindValues);
    }

    protected void performWrite(Connection conn, TableDescriptor table, SqlStatementInfo statementInfo, List<JdbcSinkRecord> records) throws SQLException {
        performWrite(conn, statementInfo, records, (record, queryBinder) -> bindValues(table, record, queryBinder));
    }

    private void performWrite(Connection conn, SqlStatementInfo statementInfo, List<JdbcSinkRecord> records,
                              BiConsumer<JdbcSinkRecord, QueryBinder> valueBinder)
            throws SQLException {
        try (PreparedStatement prepareStatement = conn.prepareStatement(statementInfo.statement())) {
            QueryBinder queryBinder = getQueryBinderResolver().resolve(prepareStatement);
            Stopwatch allbindStopwatch = Stopwatch.reusable();
            allbindStopwatch.start();

            for (JdbcSinkRecord record : records) {
                valueBinder.accept(record, queryBinder);
                prepareStatement.addBatch();
            }

            allbindStopwatch.stop();
            LOGGER.trace("[PERF] All records bind execution time {}", allbindStopwatch.durations());

            Stopwatch executeStopwatch = Stopwatch.reusable();
            executeStopwatch.start();
            int[] batchResult = prepareStatement.executeBatch();
            executeStopwatch.stop();
            for (int updateCount : batchResult) {
                if (updateCount == Statement.EXECUTE_FAILED) {
                    throw new BatchUpdateException("Execution failed for part of the batch", batchResult);
                }
            }
            LOGGER.trace("[PERF] Execute batch execution time {}", executeStopwatch.durations());
        }
    }

    protected void bindValues(JdbcSinkRecord record, QueryBinder queryBinder) {
        int index;
        if (record.isDelete()) {
            bindKeyValuesToQuery(record, queryBinder, 1);
            return;
        }

        switch (getConfig().getInsertMode()) {
            case INSERT:
            case UPSERT:
                index = bindKeyValuesToQuery(record, queryBinder, 1);
                bindNonKeyValuesToQuery(record, queryBinder, index);
                break;
            case UPDATE:
                index = bindNonKeyValuesToQuery(record, queryBinder, 1);
                bindKeyValuesToQuery(record, queryBinder, index);
                break;
        }
    }

    protected void bindValues(TableDescriptor table, JdbcSinkRecord record, QueryBinder queryBinder) {
        int index;
        if (record.isDelete()) {
            bindKeyValuesToQuery(table, record, queryBinder, 1);
            return;
        }

        switch (getConfig().getInsertMode()) {
            case INSERT:
            case UPSERT:
                index = bindKeyValuesToQuery(table, record, queryBinder, 1);
                bindNonKeyValuesToQuery(table, record, queryBinder, index);
                break;
            case UPDATE:
                index = bindNonKeyValuesToQuery(table, record, queryBinder, 1);
                bindKeyValuesToQuery(table, record, queryBinder, index);
                break;
        }
    }

    /**
     * Get SQL statement for a list of records.
     * Tries to use batch operations (like UNNEST for PostgreSQL) if available and enabled,
     * otherwise falls back to standard single-record statement with JDBC batching.
     */
    protected SqlStatementInfo getSqlStatementInfo(TableDescriptor table, List<JdbcSinkRecord> records) {
        if (records.isEmpty()) {
            throw new DataException("Cannot generate SQL statement for empty record list");
        }

        validateRecords(table, records);

        // Get first record for basic checks and fallback
        JdbcSinkRecord firstRecord = records.get(0);

        if (!firstRecord.isDelete()) {
            switch (getConfig().getInsertMode()) {
                case INSERT:
                    // Try batch insert first (e.g., UNNEST for PostgreSQL)
                    Optional<String> batchInsert = dialect.getBatchInsertStatement(table, records);
                    if (batchInsert.isPresent()) {
                        LOGGER.debug("Using batch INSERT statement with {} records", records.size());
                        return new SqlStatementInfo(batchInsert.get(), true, false);
                    }
                    return new SqlStatementInfo(dialect.getInsertStatement(table, firstRecord), false, false);

                case UPSERT:
                    if (firstRecord.keyFieldNames().isEmpty()) {
                        throw new ConnectException("Cannot write to table " + table.getId().name() + " with no key fields defined.");
                    }
                    // Try batch upsert first (e.g., UNNEST with ON CONFLICT for PostgreSQL)
                    Optional<String> batchUpsert = dialect.getBatchUpsertStatement(table, records);
                    if (batchUpsert.isPresent()) {
                        LOGGER.debug("Using batch UPSERT statement with {} records", records.size());
                        return new SqlStatementInfo(batchUpsert.get(), true, false);
                    }
                    return new SqlStatementInfo(dialect.getUpsertStatement(table, firstRecord), false, false);

                case UPDATE:
                    // UPDATE doesn't have batch optimization yet
                    return new SqlStatementInfo(dialect.getUpdateStatement(table, firstRecord), false, false);
            }
        }
        else {
            // DELETE doesn't have batch optimization yet
            return new SqlStatementInfo(dialect.getDeleteStatement(table, firstRecord), false, true);
        }
        throw new DataException(String.format("Unable to get SQL statement for %s", firstRecord));
    }

    private static boolean isLockConflict(Throwable throwable) {
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            if (current instanceof LockAcquisitionException) {
                return true;
            }
        }
        return false;
    }

    protected void validateRecords(TableDescriptor table, List<JdbcSinkRecord> records) {
        for (JdbcSinkRecord record : records) {
            if (record.isDelete()) {
                validateFieldValues(table, record, record.filteredKey(), record.keyFieldNames());
            }
            else {
                validateFieldValues(table, record, record.filteredKey(), record.keyFieldNames());
                validateFieldValues(table, record, record.getPayload(), record.nonKeyFieldNames());
            }
        }
    }

    private void validateFieldValues(TableDescriptor table, JdbcSinkRecord record, Struct source, Set<String> fieldNames) {
        if (source == null) {
            return;
        }
        for (String fieldName : fieldNames) {
            final JdbcFieldDescriptor field = record.jdbcFields().get(fieldName);
            final var column = dialect.resolveColumn(table, field);
            final Object value = field.getSchema().isOptional() ? source.getWithoutDefault(fieldName) : source.get(fieldName);
            dialect.validateValue(field, column, value);
        }
    }

}
