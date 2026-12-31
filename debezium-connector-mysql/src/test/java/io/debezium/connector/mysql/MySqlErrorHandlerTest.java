/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.binlog.BinlogErrorHandler;
import io.debezium.connector.binlog.BinlogErrorHandlerTest;
import io.debezium.pipeline.DataChangeEvent;

public class MySqlErrorHandlerTest extends BinlogErrorHandlerTest {

    @Override
    protected BinlogErrorHandler createErrorHandler() {
        return new MySqlErrorHandler(
                new MySqlConnectorConfig(Configuration.create()
                        .with(MySqlConnectorConfig.HOSTNAME, "localhost")
                        .with(MySqlConnectorConfig.PORT, 3306)
                        .with(MySqlConnectorConfig.USER, "mysqluser")
                        .with(MySqlConnectorConfig.PASSWORD, "mysqlpw")
                        .with(MySqlConnectorConfig.SERVER_ID, 18765)
                        .with(MySqlConnectorConfig.TOPIC_PREFIX, "mysql-server")
                        .build()),
                new ChangeEventQueue.Builder<DataChangeEvent>().build(), null);
    }
}
