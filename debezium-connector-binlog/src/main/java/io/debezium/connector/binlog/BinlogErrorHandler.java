/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Set;

import org.apache.kafka.connect.source.SourceConnector;

import com.github.shyiko.mysql.binlog.network.ServerException;

import io.debezium.annotation.Immutable;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.util.Collect;

/**
 * Common error handler for the binlog-based connectors.
 *
 * @author Jiri Pechanec
 */
public abstract class BinlogErrorHandler extends ErrorHandler {

    @Immutable
    private static final Set<Integer> NON_RETRIABLE_ERROR_CODES = Collect.unmodifiableSet(
            1236 // ER_MASTER_FATAL_ERROR_READING_BINLOG
    );

    protected BinlogErrorHandler(Class<? extends SourceConnector> connectorType, BinlogConnectorConfig connectorConfig, ChangeEventQueue<?> queue,
                                 ErrorHandler replacedErrorHandler) {
        super(connectorType, connectorConfig, queue, replacedErrorHandler);
    }

    @Override
    protected Set<Class<? extends Exception>> communicationExceptions() {
        return Collect.unmodifiableSet(IOException.class, SQLException.class);
    }

    @Override
    protected boolean isRetriable(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException) {
                if (NON_RETRIABLE_ERROR_CODES.contains(sqlException.getErrorCode())) {
                    return false;
                }
            }
            // An error that the server sends while streaming the binlog arrives as a ServerException, which is an IOException
            else if (cause instanceof ServerException serverException) {
                if (NON_RETRIABLE_ERROR_CODES.contains(serverException.getErrorCode())) {
                    return false;
                }
            }
        }
        return super.isRetriable(throwable);
    }
}
