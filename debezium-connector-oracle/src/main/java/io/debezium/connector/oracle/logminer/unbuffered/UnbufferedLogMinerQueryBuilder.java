/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.unbuffered;

import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.debezium.common.annotation.Incubating;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.logminer.AbstractLogMinerQueryBuilder;
import io.debezium.util.Strings;

/**
 * Builder that creates an Oracle LogMiner query for the unbuffered adapter implementation.
 *
 * @author Chris Cranford
 */
@Incubating
public class UnbufferedLogMinerQueryBuilder extends AbstractLogMinerQueryBuilder {

    public UnbufferedLogMinerQueryBuilder(OracleConnectorConfig connectorConfig) {
        super(connectorConfig);
    }

    @Override
    protected String getPredicates() {
        final StringBuilder predicates = new StringBuilder(1024);

        // For DDL operations, the COMMIT_SCN column is NULL when using COMMITTED_DATA_ONLY mode,
        // and so we use the INFO field combined with the COMMIT_SCN field to retrieve those
        // specific rows.
        predicates.append("(COMMIT_SCN >= ? AND COMMIT_SCN < ? OR (COMMIT_SCN IS NULL AND ").append(getDdlInfoPredicate()).append("))");

        final String multiTenantPredicate = getMultiTenantPredicate();
        if (!Strings.isNullOrEmpty(multiTenantPredicate)) {
            predicates.append(" AND ").append(multiTenantPredicate);
        }

        predicates.append(" AND OPERATION_CODE IN (").append(getOperationCodes()).append(")");

        final String userNamePredicate = getUserNamePredicate();
        if (!Strings.isNullOrEmpty(userNamePredicate)) {
            predicates.append(" AND ").append(userNamePredicate);
        }

        final String clientIdPredicate = getClientIdPredicate();
        if (!Strings.isNullOrEmpty(clientIdPredicate)) {
            predicates.append(" AND ").append(clientIdPredicate);
        }

        final String namePredicates = Stream.of(getTableNamePredicate(), getSchemaNamePredicate())
                .filter(predicate -> !Strings.isNullOrEmpty(predicate))
                .collect(Collectors.joining(" AND "));
        if (!namePredicates.isEmpty()) {
            predicates.append(" AND ");
            if (isDroppedTableRecovery() && !connectorConfig.storeOnlyCapturedTables()) {
                // LogMiner reports the DDL that renames a table to a captured name with the old name, so the DDL of all
                // tables is read, as the buffered adapter does
                predicates.append("((").append(namePredicates).append(")").append(getDdlPredicate()).append(")");
            }
            else {
                predicates.append(namePredicates);
            }
        }

        return predicates.toString();
    }

    private String getDdlInfoPredicate() {
        // The column numbers of a dropped table are only trusted when every statement that changed the table was read,
        // also one executed from PL/SQL, which the buffered adapter reads as well
        if (isDroppedTableRecovery()) {
            return "(INFO = ' DDL' OR INFO LIKE 'USER DDL%')";
        }
        return "INFO IN (' DDL', 'USER DDL (PlSql=0 RecDep=0)')";
    }

    private String getOperationCodes() {
        if (connectorConfig.isLobEnabled()) {
            return "1,2,3,5,6,7,9,10,11,27,29,34,36,68,70,71,91,92,93,255";
        }
        return "1,2,3,5,6,7,27,34,36,255";
    }

}
