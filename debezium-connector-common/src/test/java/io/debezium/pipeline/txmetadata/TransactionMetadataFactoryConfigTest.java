/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.txmetadata;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.doc.FixFor;

/**
 * Tests how {@link CommonConnectorConfig} provides the configured transaction metadata factory.
 */
public class TransactionMetadataFactoryConfigTest {

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldReturnSameFactoryInstanceOnEveryCall() {
        final TestConnectorConfig config = new TestConnectorConfig(Configuration.create().build());
        assertThat(config.getTransactionMetadataFactory()).isInstanceOf(DefaultTransactionMetadataFactory.class);
        assertThat(config.getTransactionMetadataFactory()).isSameAs(config.getTransactionMetadataFactory());
    }

    @Test
    @FixFor("debezium/dbz#3242")
    public void shouldProvideCustomFactoryAndNewContextOnEveryCall() {
        final TestConnectorConfig config = new TestConnectorConfig(
                TestTransactionMetadataFactory.configure(Configuration.create()).build());
        assertThat(config.getTransactionMetadataFactory()).isInstanceOf(TestTransactionMetadataFactory.class);

        final TransactionContext first = config.getTransactionMetadataFactory().getTransactionContext();
        final TransactionContext second = config.getTransactionMetadataFactory().getTransactionContext();
        assertThat(first).isInstanceOf(TestTransactionMetadataFactory.TestTransactionContext.class);
        assertThat(first).isNotSameAs(second);
    }

    private static final class TestConnectorConfig extends CommonConnectorConfig {

        TestConnectorConfig(Configuration config) {
            super(config, 0);
        }

        @Override
        public String getContextName() {
            return "test";
        }

        @Override
        public String getConnectorName() {
            return "test";
        }

        @Override
        public EnumeratedValue getSnapshotMode() {
            return null;
        }

        @Override
        public Optional<EnumeratedValue> getSnapshotLockingMode() {
            return Optional.empty();
        }

        @Override
        protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
            return null;
        }
    }
}
