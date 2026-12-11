/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import io.debezium.connector.common.DebeziumHeaders;
import io.debezium.doc.FixFor;

class EventPositionsTest {

    @Test
    @FixFor("debezium/dbz#3265")
    void readsThePositionFromTheHeaderOfTheRecord() {
        final ConnectHeaders headers = new ConnectHeaders();
        headers.addString(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER, "1|{server=inventory}|lsn=100");
        final SourceRecord record = record(headers);

        assertThat(EventPositions.of(record)).contains("1|{server=inventory}|lsn=100");
        assertThat(new EmbeddedEngineChangeEvent<>("key", "value", List.of(), record).eventPosition()).contains("1|{server=inventory}|lsn=100");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void isEmptyWithoutTheHeader() {
        final SourceRecord record = record(new ConnectHeaders());

        assertThat(EventPositions.of(record)).isEmpty();
        assertThat(EventPositions.of(null)).isEmpty();
        assertThat(new EmbeddedEngineChangeEvent<>("key", "value", List.of(), record).eventPosition()).isEmpty();
    }

    private static SourceRecord record(ConnectHeaders headers) {
        return new SourceRecord(Map.of("server", "inventory"), Map.of("lsn", 100), "topic", null, null, null, null, "value", null, headers);
    }
}
