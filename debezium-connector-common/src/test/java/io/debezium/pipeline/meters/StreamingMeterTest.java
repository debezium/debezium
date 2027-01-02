/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.meters;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.TableId;
import io.debezium.spi.schema.DataCollectionId;

/**
 * Unit tests for the lag measurement of {@link StreamingMeter}.
 */
public class StreamingMeterTest {

    private static final long LAG_MS = 500L;
    private static final TableId TABLE_ID = TableId.parse("db.schema.table");

    private final EventMetadataProvider metadataProvider = new EventMetadataProvider() {
        @Override
        public Instant getEventTimestamp(DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return Instant.now().minusMillis(LAG_MS);
        }

        @Override
        public Map<String, String> getEventSourcePosition(DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return null;
        }

        @Override
        public String getTransactionId(DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return null;
        }
    };

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldExposeLagRightAfterEvent() {
        final var meter = meter(Configuration.empty());

        meter.onEvent(TABLE_ID, null, null, null);

        assertThat(meter.getMilliSecondsBehindSource()).isGreaterThanOrEqualTo(LAG_MS);
        assertThat(meter.getMilliSecondsBehindSourceMinValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceMaxValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceAverageValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceP50()).isNotNull();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldResetLag() {
        final var meter = meter(Configuration.empty());
        meter.onEvent(TABLE_ID, null, null, null);

        meter.resetLagBehindSource();

        assertThat(meter.getMilliSecondsBehindSource()).isEqualTo(-1L);
        assertThat(meter.getMilliSecondsBehindSourceMinValue()).isNull();
        assertThat(meter.getMilliSecondsBehindSourceP50()).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3298")
    public void shouldReturnNullQuantilesWhenStatisticsDisabled() {
        final var meter = meter(Configuration.create().with(CommonConnectorConfig.STATISTICS_METRICS_ENABLED, false).build());

        meter.onEvent(TABLE_ID, null, null, null);

        assertThat(meter.getMilliSecondsBehindSource()).isGreaterThanOrEqualTo(LAG_MS);
        assertThat(meter.getMilliSecondsBehindSourceMinValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceMaxValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceAverageValue()).isNotNull();
        assertThat(meter.getMilliSecondsBehindSourceP50()).isNull();
        assertThat(meter.getMilliSecondsBehindSourceP95()).isNull();
        assertThat(meter.getMilliSecondsBehindSourceP99()).isNull();
    }

    private StreamingMeter meter(Configuration config) {
        return new StreamingMeter(new TestConnectorConfig(config), Collections::emptyList, metadataProvider);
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
