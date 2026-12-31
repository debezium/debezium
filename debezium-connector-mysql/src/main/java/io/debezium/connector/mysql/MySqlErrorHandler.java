/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.binlog.BinlogErrorHandler;
import io.debezium.pipeline.ErrorHandler;

/**
 * Error handler for MySQL.
 *
 * @author Jiri Pechanec
 */
public class MySqlErrorHandler extends BinlogErrorHandler {

    public MySqlErrorHandler(MySqlConnectorConfig connectorConfig, ChangeEventQueue<?> queue, ErrorHandler replacedErrorHandler) {
        super(MySqlConnector.class, connectorConfig, queue, replacedErrorHandler);
    }
}
