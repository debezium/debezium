/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Header;
import org.junit.jupiter.api.Test;

import io.debezium.connector.common.DebeziumHeaders;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;

class EventPositionHeadersTest {

    private static final Map<String, ?> PARTITION = Map.of("server", "inventory");

    private final EventPositionHeaders positions = new EventPositionHeaders();

    @Test
    @FixFor("debezium/dbz#3265")
    void addsThePositionWithTheVersionAndTheSourcePartition() {
        final Map<String, Object> partition = new LinkedHashMap<>();
        partition.put("server", "inventory");
        partition.put("database", "orders");
        final ConnectHeaders headers = new ConnectHeaders();
        headers.addString("other", "value");

        final ConnectHeaders withPosition = positions.addTo(headers, partition, at("lsn=100"));

        assertThat(position(withPosition)).isEqualTo("1|{database=orders, server=inventory}|lsn=100");
        assertThat(withPosition.lastWithName("other").value()).isEqualTo("value");
        // The headers of the emitter are not changed.
        assertThat(position(headers)).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void numbersTheRecordsThatFollowOneWithTheSamePosition() {
        assertThat(position(positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100")))).isEqualTo("1|{server=inventory}|lsn=100");
        assertThat(position(positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100")))).isEqualTo("1|{server=inventory}|lsn=100#1");
        assertThat(position(positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100")))).isEqualTo("1|{server=inventory}|lsn=100#2");
        assertThat(position(positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=101")))).isEqualTo("1|{server=inventory}|lsn=101");
        // The same position in another partition is another position.
        assertThat(position(positions.addTo(new ConnectHeaders(), Map.of("server", "other"), at("lsn=101")))).isEqualTo("1|{server=other}|lsn=101");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void addsNoPositionWhenTheConnectorTellsNone() {
        final ConnectHeaders headers = new ConnectHeaders();
        assertThat(positions.addTo(headers, PARTITION, at(null))).isSameAs(headers);
        assertThat(position(headers)).isNull();

        // A record without a position ends the run of records with the same position.
        positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100"));
        positions.addTo(new ConnectHeaders(), PARTITION, at(null));
        assertThat(position(positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100")))).isEqualTo("1|{server=inventory}|lsn=100");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void replacesAPositionTheHeadersAlreadyHave() {
        final ConnectHeaders headers = positions.addTo(new ConnectHeaders(), PARTITION, at("lsn=100"));

        // The tombstone of a delete copies the headers of the delete.
        final ConnectHeaders tombstone = positions.addTo(new ConnectHeaders(headers), PARTITION, at("lsn=100"));

        assertThat(tombstone.allWithName(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER)).toIterable().hasSize(1);
        assertThat(position(tombstone)).isEqualTo("1|{server=inventory}|lsn=100#1");
    }

    private static OffsetContext at(String position) {
        final OffsetContext offset = mock(OffsetContext.class);
        when(offset.getEventPosition()).thenReturn(Optional.ofNullable(position));
        return offset;
    }

    private static String position(ConnectHeaders headers) {
        final Header header = headers.lastWithName(DebeziumHeaders.DEBEZIUM_EVENT_POSITION_HEADER);
        return header == null ? null : (String) header.value();
    }
}
