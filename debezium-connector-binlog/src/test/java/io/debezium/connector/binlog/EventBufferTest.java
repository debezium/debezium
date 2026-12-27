/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.MariadbGtidEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;

import io.debezium.connector.binlog.BinlogStreamingChangeEventSource.BinlogPosition;
import io.debezium.connector.binlog.metrics.BinlogStreamingChangeEventSourceMetrics;
import io.debezium.doc.FixFor;

/**
 * Verifies what the buffer hands over when a transaction starts inside another one, because the client has reconnected there.
 */
class EventBufferTest {

    private final List<Event> handled = new ArrayList<>();
    private BinlogStreamingChangeEventSource<BinlogPartition, BinlogOffsetContext<?>> source;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        source = mock(BinlogStreamingChangeEventSource.class);
        when(source.unwrapData(any())).thenCallRealMethod();
        when(source.getMetrics()).thenReturn(mock(BinlogStreamingChangeEventSourceMetrics.class));
        doAnswer(invocation -> {
            handled.add(invocation.getArgument(3));
            return null;
        }).when(source).handleEvent(any(), any(), any(), any());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = { "QUERY", "MARIADB_GTID" })
    @FixFor("debezium/dbz#3377")
    void shouldHandOverTheSecondStartBeforeItsRows(EventType startType) {
        final List<Event> events = List.of(start(startType), event(EventType.WRITE_ROWS, null), start(startType), event(EventType.WRITE_ROWS, null));
        addToBuffer(new EventBuffer<>(100, source, null), events);

        assertThat(handled).containsExactlyElementsOf(events);
    }

    @Test
    @FixFor("debezium/dbz#3377")
    void shouldDropTheSecondStartAfterRewind() {
        final var firstNotBuffered = new BinlogPosition("binlog.000001", 200);
        final var secondStart = new BinlogPosition("binlog.000001", 100);
        when(source.getCurrentBinlogPosition()).thenReturn(firstNotBuffered, secondStart, firstNotBuffered);
        final var buffer = new EventBuffer<>(2, source, null);
        final List<Event> buffered = List.of(start(EventType.QUERY), event(EventType.WRITE_ROWS, null));
        // The client reads the rest of the first transaction and another one before it comes back from the rewind
        final List<Event> rest = List.of(event(EventType.WRITE_ROWS, null), event(EventType.XID, null), start(EventType.QUERY), event(EventType.XID, null));
        doAnswer(invocation -> {
            addToBuffer(buffer, rest);
            return null;
        }).when(source).rewindBinaryLogClient(null, firstNotBuffered);

        addToBuffer(buffer, buffered);
        // The second row does not fit into the buffer. So at the second start the client goes back to this row.
        addToBuffer(buffer, List.of(event(EventType.WRITE_ROWS, null), start(EventType.QUERY)));

        assertThat(handled).containsExactlyElementsOf(Stream.concat(buffered.stream(), rest.stream()).toList());
    }

    private static void addToBuffer(EventBuffer<?, BinlogPartition, BinlogOffsetContext<?>> buffer, List<Event> events) {
        events.forEach(event -> buffer.add(null, null, event));
    }

    private static Event start(EventType type) {
        if (type == EventType.MARIADB_GTID) {
            return event(type, new MariadbGtidEventData());
        }
        final var begin = new QueryEventData();
        begin.setSql("BEGIN");
        return event(type, begin);
    }

    private static Event event(EventType type, EventData data) {
        final var header = new EventHeaderV4();
        header.setEventType(type);
        return new Event(header, data);
    }
}
