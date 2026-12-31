/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.binlog.BinlogErrorHandler;
import io.debezium.connector.binlog.BinlogErrorHandlerTest;
import io.debezium.pipeline.DataChangeEvent;

public class MariaDbErrorHandlerTest extends BinlogErrorHandlerTest {

    @Override
    protected BinlogErrorHandler createErrorHandler() {
        return new MariaDbErrorHandler(
                new MariaDbConnectorConfig(Configuration.create()
                        .with(MariaDbConnectorConfig.HOSTNAME, "localhost")
                        .with(MariaDbConnectorConfig.PORT, 3306)
                        .with(MariaDbConnectorConfig.USER, "mariadbuser")
                        .with(MariaDbConnectorConfig.PASSWORD, "mariadbpw")
                        .with(MariaDbConnectorConfig.SERVER_ID, 18765)
                        .with(MariaDbConnectorConfig.TOPIC_PREFIX, "mariadb-server")
                        .build()),
                new ChangeEventQueue.Builder<DataChangeEvent>().build(), null);
    }
}
