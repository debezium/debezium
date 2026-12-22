/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.Arrays;
import java.util.List;

import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.logminer.AbstractLogMinerQueryBuilder;
import io.debezium.util.Strings;

/**
 * A builder that is responsible for producing the query to be executed against LogMiner when operating
 * in buffered mode, where redo logs are read without using {@code COMMITTED_DATA_ONLY} mode.
 *
 * @author Chris Cranford
 */
public class BufferedLogMinerQueryBuilder extends AbstractLogMinerQueryBuilder {

    private static final List<Integer> OPERATION_CODES_LOB = Arrays.asList(1, 2, 3, 6, 7, 9, 10, 11, 27, 29, 34, 36, 68, 70, 71, 91, 92, 93, 255);
    private static final List<Integer> OPERATION_CODES_NO_LOB = Arrays.asList(1, 2, 3, 6, 7, 27, 34, 36, 255);

    public BufferedLogMinerQueryBuilder(OracleConnectorConfig connectorConfig) {
        super(connectorConfig);
    }

    @Override
    protected String getPredicates() {
        final StringBuilder query = new StringBuilder(1024);

        // These bind parameters will be bound when the query is executed by the caller.
        query.append("SCN > ? AND SCN <= ?");

        // Transactions cannot span across multiple pluggable database boundaries.
        // Therefore, it is safe to apply the multi-tenant restriction to the full query when
        // the connector is configured to connector to a multi-tenant environment.
        final String multiTenantPredicate = getMultiTenantPredicate();
        if (!multiTenantPredicate.isEmpty()) {
            query.append(" AND ").append(multiTenantPredicate);
        }

        query.append(" AND ");
        // With the dropped table recovery, the CREATE and DROP of every table is read to learn the object ids of the
        // tables that are not captured, see AbstractLogMinerStreamingChangeEventSource#isObjectIdOfExcludedTable.
        final boolean readAllDdl = connectorConfig.isLogMiningDroppedTableRecovery() && connectorConfig.storeOnlyCapturedTables();
        if (readAllDdl) {
            query.append("(");
        }
        if (!connectorConfig.storeOnlyCapturedTables()) {
            query.append("((");
        }

        // Operations predicate
        // This predicate never returns EMPTY; so inline directly.
        query.append(getOperationCodePredicate());

        // Include/Exclude usernames
        final String userNamePredicate = getUserNamePredicate();
        if (!userNamePredicate.isEmpty()) {
            query.append(" AND ").append(userNamePredicate);
        }

        // Include/Exclude clients
        final String clientIdPredicate = getClientIdPredicate();
        if (!clientIdPredicate.isEmpty()) {
            query.append(" AND ").append(clientIdPredicate);
        }

        // Generate the schema-based predicates
        final String schemasPredicate = getSchemaNamePredicate();
        if (!schemasPredicate.isEmpty()) {
            query.append(" AND ").append(schemasPredicate);
        }

        // Generate the table-based predicates
        final String tablesPredicate = getTableNamePredicate();
        if (!tablesPredicate.isEmpty()) {
            query.append(" AND ").append(tablesPredicate);
        }

        if (!connectorConfig.storeOnlyCapturedTables()) {
            query.append(")").append(getDdlPredicate()).append(")");
        }

        if (readAllDdl) {
            query.append(getDdlPredicate());
            if (!schemasPredicate.isEmpty()) {
                query.append(" AND ").append(schemasPredicate);
            }
            query.append(")");
        }

        return query.toString();
    }

    @Override
    protected String getUserNamePredicate() {
        final String userNamePredicate = super.getUserNamePredicate();
        if (!Strings.isNullOrEmpty(userNamePredicate)) {
            return applyToNonTransactionMarkers(userNamePredicate);
        }
        return userNamePredicate;
    }

    @Override
    protected String getClientIdPredicate() {
        final String clientIdPredicate = super.getClientIdPredicate();
        if (!Strings.isNullOrBlank(clientIdPredicate)) {
            return applyToNonTransactionMarkers(clientIdPredicate);
        }
        return clientIdPredicate;
    }

    protected String applyToNonTransactionMarkers(String fragment) {
        return "(CASE WHEN OPERATION_CODE IN (6,7,36) THEN 1 ELSE CASE WHEN " + fragment + " THEN 1 ELSE 0 END END = 1)";
    }

    /**
     * Get the redo entry operation code predicate.
     *
     * @return operation code predicate, never {@code null} nor empty.
     */
    private String getOperationCodePredicate() {
        // This predicate excepts that if we are limiting data to a pluggable database (PDB) that another
        // predicate has been applied to restrict the operations to only that PDB. This predicate will be
        // generated to capture the following operations as a baseline:
        //
        // INSERT (1), UPDATE (2), DELETE (3),
        // START (6), COMMIT (7), ROLLBACK (36),
        // MISSING_SCN (34), UNSUPPORTED (255)
        //
        // When the connector is configured to capture LOB operations, the connector will also
        // capture operations related to LOB columns, those operations are:
        //
        // SElECT_LOB_LOCATOR (9), LOB_WRITE (10), LOB_WRITE (11), LOB_ERASE (29)
        //
        final StringBuilder predicate = new StringBuilder();

        // Handle all operations except DDL changes
        final InClause operationInClause = InClause.builder().withField("OPERATION_CODE");
        operationInClause.withValues(getOperationCodesList());
        predicate.append("(").append(operationInClause.build());

        // Every INTERNAL row, and the unnamed operation 118, of which the undo resolution decides at commit which
        // ones it reads; they carry no table, so the table filters never narrow them
        if (connectorConfig.isLogMiningIncludeInternalEvents()) {
            predicate.append(" OR OPERATION_CODE IN (0, 118)");
        }

        // Handle DDL operations
        if (connectorConfig.storeOnlyCapturedTables()) {
            predicate.append(getDdlPredicate());
        }

        return predicate.append(")").toString();
    }

    private static String getDdlPredicate() {
        return " OR (OPERATION_CODE = 5 AND INFO NOT LIKE 'INTERNAL DDL%')";
    }

    @Override
    protected String getSqlRedoColumn() {
        // The redo SQL of an INTERNAL row is never read, so it is not sent
        if (connectorConfig.isLogMiningIncludeInternalEvents()) {
            return "CASE WHEN OPERATION_CODE IN (0, 118) THEN NULL ELSE SQL_REDO END SQL_REDO";
        }
        return super.getSqlRedoColumn();
    }

    private List<Integer> getOperationCodesList() {
        return connectorConfig.isLobEnabled() ? OPERATION_CODES_LOB : OPERATION_CODES_NO_LOB;
    }
}
