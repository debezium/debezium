/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mariadb;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.txmetadata.TestTransactionMetadataFactory;

/**
 * Unit tests for {@link MariaDbOffsetContext} and its {@link MariaDbOffsetContext.Loader}.
 */
public class MariaDbOffsetContextTest {

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldUseTransactionContextFromTransactionMetadataFactory() {
        final MariaDbConnectorConfig config = new MariaDbConnectorConfig(
                TestTransactionMetadataFactory.configure(Configuration.create()
                        .with(CommonConnectorConfig.TOPIC_PREFIX, "server"))
                        .build());

        final MariaDbOffsetContext offsetContext = MariaDbOffsetContext.initial(config);
        final MariaDbOffsetContext.Loader loader = new MariaDbOffsetContext.Loader(config);

        TestTransactionMetadataFactory.assertContextRoundTrip(
                offsetContext.getTransactionContext(),
                tx -> offsetContext.getOffset(),
                offset -> loader.load(offset).getTransactionContext());
    }
}
