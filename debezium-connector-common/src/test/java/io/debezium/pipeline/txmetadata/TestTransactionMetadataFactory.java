/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.txmetadata;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.relational.TableId;

/**
 * A custom {@link io.debezium.pipeline.txmetadata.spi.TransactionMetadataFactory} for tests that provides a
 * {@link TestTransactionContext}, which stores an additional per-transaction attribute in the offsets.
 *
 * @author Chris Cranford
 */
public class TestTransactionMetadataFactory extends DefaultTransactionMetadataFactory {

    public TestTransactionMetadataFactory(Configuration configuration) {
        super(configuration);
    }

    @Override
    public TransactionContext getTransactionContext() {
        return new TestTransactionContext();
    }

    /**
     * Returns the configuration with the {@code transaction.metadata.factory} set to this factory.
     *
     * @param builder the configuration builder, should not be {@code null}
     * @return the configuration builder
     */
    public static Configuration.Builder configure(Configuration.Builder builder) {
        return builder.with(CommonConnectorConfig.TRANSACTION_METADATA_FACTORY, TestTransactionMetadataFactory.class.getName());
    }

    /**
     * Verifies that the given transaction context is a {@link TestTransactionContext}, populates it with an
     * active transaction, a per-table count and the custom attribute, stores it in the offsets using the
     * provided function, reloads it using the provided function and verifies the state survives.
     *
     * @param initialContext the transaction context of a freshly created offset context
     * @param getOffset function that returns the offsets of the offset context
     * @param reload function that loads the transaction context from the offsets
     */
    public static void assertContextRoundTrip(TransactionContext initialContext,
                                              Function<TransactionContext, Map<String, ?>> getOffset,
                                              Function<Map<String, ?>, TransactionContext> reload) {
        assertThat(initialContext).isInstanceOf(TestTransactionContext.class);

        final TestTransactionContext context = (TestTransactionContext) initialContext;
        context.beginTransaction("tx-1");
        final TableId tableId = new TableId("db", "schema", "table");
        context.event(tableId);
        context.event(tableId);
        context.setTenant("tenant-a");

        final Map<String, Object> offset = new HashMap<>(getOffset.apply(context));
        assertThat(offset).containsEntry(TestTransactionContext.OFFSET_TENANT, "tenant-a");
        assertThat(offset).containsEntry(TransactionContext.OFFSET_TRANSACTION_ID, "tx-1");

        final TransactionContext reloaded = reload.apply(offset);
        assertThat(reloaded).isInstanceOf(TestTransactionContext.class);
        assertThat(reloaded.getTransactionId()).isEqualTo("tx-1");
        assertThat(reloaded.getPerTableEventCount()).containsEntry("db.schema.table", 2L);
        assertThat(reloaded.getTotalEventCount()).isEqualTo(2L);
        assertThat(((TestTransactionContext) reloaded).getTenant()).isEqualTo("tenant-a");
    }

    /**
     * A transaction context that keeps an additional attribute in the offsets.
     */
    public static class TestTransactionContext extends TransactionContext {

        public static final String OFFSET_TENANT = "transaction_tenant";

        private String tenant;

        public String getTenant() {
            return tenant;
        }

        public void setTenant(String tenant) {
            this.tenant = tenant;
        }

        @Override
        public Map<String, Object> store(Map<String, Object> offset) {
            super.store(offset);
            if (tenant != null) {
                offset.put(OFFSET_TENANT, tenant);
            }
            return offset;
        }

        @Override
        public TransactionContext newTransactionContextFromOffsets(Map<String, ?> offsets) {
            final TransactionContext loaded = TransactionContext.load(offsets);
            final TestTransactionContext context = new TestTransactionContext();
            context.setTransactionId(loaded.getTransactionId());
            context.putPerTableEventCount(loaded.getPerTableEventCount());
            context.setTotalEventCount(loaded.getTotalEventCount());
            context.setTenant((String) offsets.get(OFFSET_TENANT));
            return context;
        }
    }
}
