/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.txmetadata.TestTransactionMetadataFactory;

/**
 * Unit tests for {@link MySqlOffsetContext} and its {@link MySqlOffsetContext.Loader}.
 */
public class MySqlOffsetContextTest {

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldUseTransactionContextFromTransactionMetadataFactory() {
        final MySqlConnectorConfig config = new MySqlConnectorConfig(
                TestTransactionMetadataFactory.configure(Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "server"))
                        .build());

        final MySqlOffsetContext offsetContext = MySqlOffsetContext.initial(config);
        final MySqlOffsetContext.Loader loader = new MySqlOffsetContext.Loader(config);

        TestTransactionMetadataFactory.assertContextRoundTrip(
                offsetContext.getTransactionContext(),
                tx -> offsetContext.getOffset(),
                offset -> loader.load(offset).getTransactionContext());
    }
}
