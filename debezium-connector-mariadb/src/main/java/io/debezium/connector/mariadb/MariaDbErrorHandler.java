/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.binlog.BinlogErrorHandler;
import io.debezium.pipeline.ErrorHandler;

/**
 * Error handler for MariaDB.
 *
 * @author Chris Cranford
 */
public class MariaDbErrorHandler extends BinlogErrorHandler {

    public MariaDbErrorHandler(MariaDbConnectorConfig connectorConfig, ChangeEventQueue<?> queue, ErrorHandler replacedErrorHandler) {
        super(MariaDbConnector.class, connectorConfig, queue, replacedErrorHandler);
    }
}
