/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.jupiter.api.Test;

import com.github.luben.zstd.Zstd;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig.EventProcessingFailureHandlingMode;

/**
 * Unit tests for {@link TransactionPayloadDeserializer} and the {@link TransactionPayloadEventReader} that reads the
 * events of the payloads it returns.
 * <p>
 * The payloads consist of a table map event, one insert event per row and an XID event.
 */
public class TransactionPayloadDeserializerTest {

    private static final long TABLE_ID = 77;
    private static final int EVENT_HEADER_LENGTH = 19;

    // Type codes of the binlog events
    private static final int XID_EVENT = 16;
    private static final int TABLE_MAP_EVENT = 19;
    private static final int EXT_WRITE_ROWS_EVENT = 30;

    // Type codes of the columns
    private static final int TYPE_LONG = 3;
    private static final int TYPE_BLOB = 252;

    // First byte of a packed number that is followed by 8 bytes with the value
    private static final byte PACKED_LONG = (byte) 254;

    private final Map<Long, TableMapEventData> tableMapEventByTableId = new HashMap<>();

    @Test
    public void shouldKeepEventsCompressedUntilTheyAreRead() throws Exception {
        final byte[] events = transaction(3, 100);
        final byte[] compressed = Zstd.compress(events);

        final StreamingTransactionPayloadEventData data = deserialize(payload(compressed, (long) events.length));

        assertThat(data.getPayload()).isEqualTo(compressed);
        assertThat(data.getPayloadSize()).isEqualTo(compressed.length);
        assertThat(data.getUncompressedSize()).isEqualTo(events.length);
        // The base event deserializer iterates over the list, so it must not be null
        assertThat(data.getUncompressedEvents()).isEmpty();
        assertThat(tableMapEventByTableId).isEmpty();
    }

    @Test
    public void shouldReadPayloadThatIsDecompressedAtOnce() throws Exception {
        final byte[] events = transaction(3, 100);
        assertThat(events.length).isLessThan(TransactionPayloadEventReader.DECOMPRESS_AT_ONCE_LIMIT);

        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(events), (long) events.length));

        assertTransaction(readAll(data), 3, 100);
    }

    @Test
    public void shouldReadPayloadThatIsDecompressedWhileReading() throws Exception {
        final byte[] events = transaction(40, 50_000);
        assertThat(events.length).isGreaterThan(TransactionPayloadEventReader.DECOMPRESS_AT_ONCE_LIMIT);

        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(events), (long) events.length));

        assertTransaction(readAll(data), 40, 50_000);
    }

    @Test
    public void shouldReadEventLargerThanDecompressionBuffer() throws Exception {
        final int valueLength = 2 * TransactionPayloadEventReader.DECOMPRESS_AT_ONCE_LIMIT;
        final byte[] events = transaction(1, valueLength);

        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(events), (long) events.length));

        assertTransaction(readAll(data), 1, valueLength);
    }

    @Test
    public void shouldAcceptUncompressedSizeThatExceedsIntegerRange() throws Exception {
        // Only the declared size is that large. The reader must neither reject it nor allocate memory for it.
        final long declaredSize = 3L * Integer.MAX_VALUE;

        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(transaction(3, 100)), declaredSize));

        assertThat(data.getUncompressedSize()).isEqualTo(declaredSize);
        assertTransaction(readAll(data), 3, 100);
    }

    @Test
    public void shouldReadPayloadWithoutDeclaredUncompressedSize() throws Exception {
        // Repetitive values, so that the compressed size used as the default is too small for the events
        final byte[] events = concat(tableMapEvent(), insertEvent(0, new byte[5_000]), xidEvent());
        final byte[] compressed = Zstd.compress(events);
        assertThat(compressed.length).isLessThan(events.length);

        final StreamingTransactionPayloadEventData data = deserialize(payload(compressed, null));

        assertThat(data.getUncompressedSize()).isEqualTo(compressed.length);
        assertThat(readAll(data)).extracting(event -> event.getHeader().<EventType> getEventType())
                .containsExactly(EventType.TABLE_MAP, EventType.EXT_WRITE_ROWS, EventType.XID);
    }

    @Test
    public void shouldRegisterTableMapEventWhenItIsRead() throws Exception {
        final byte[] events = transaction(1, 100);
        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(events), (long) events.length));

        try (TransactionPayloadEventReader reader = data.openEventReader()) {
            assertThat(tableMapEventByTableId).isEmpty();

            final Event tableMapEvent = reader.next();

            assertThat(tableMapEvent.getHeader().<EventType> getEventType()).isEqualTo(EventType.TABLE_MAP);
            assertThat(tableMapEventByTableId).containsOnlyKeys(TABLE_ID);
            assertThat(tableMapEventByTableId.get(TABLE_ID).getTable()).isEqualTo("t");
        }
    }

    @Test
    public void shouldStartFromFirstEventWithEachReader() throws Exception {
        final byte[] events = transaction(3, 100);
        final StreamingTransactionPayloadEventData data = deserialize(payload(Zstd.compress(events), (long) events.length));

        assertTransaction(readAll(data), 3, 100);
        assertTransaction(readAll(data), 3, 100);
    }

    @Test
    public void shouldReadEventsBeforeTruncationAndThenFail() throws Exception {
        final byte[] events = transaction(40, 50_000);
        final byte[] compressed = Zstd.compress(events);
        final byte[] truncated = Arrays.copyOf(compressed, compressed.length / 2);
        final StreamingTransactionPayloadEventData data = deserialize(payload(truncated, (long) events.length));

        final List<Event> read = new ArrayList<>();
        try (TransactionPayloadEventReader reader = data.openEventReader()) {
            assertThatThrownBy(() -> readInto(read, reader))
                    .isInstanceOf(DebeziumException.class)
                    .hasMessageContaining("Failed to read an event from a compressed transaction payload")
                    .hasCauseInstanceOf(IOException.class);
        }

        // The table map event and some of the rows, but not all of them
        assertThat(read).hasSizeBetween(2, 40);
    }

    @Test
    public void shouldFailWhenPayloadIsNotCompressedData() throws Exception {
        final byte[] garbage = new byte[100];
        Arrays.fill(garbage, (byte) 0x55);
        final StreamingTransactionPayloadEventData data = deserialize(payload(garbage, 1_000L));

        try (TransactionPayloadEventReader reader = data.openEventReader()) {
            assertThatThrownBy(reader::next).isInstanceOf(DebeziumException.class);
        }
    }

    private StreamingTransactionPayloadEventData deserialize(byte[] payload) throws IOException {
        final TransactionPayloadDeserializer deserializer = new TransactionPayloadDeserializer(tableMapEventByTableId,
                EventProcessingFailureHandlingMode.FAIL);
        return (StreamingTransactionPayloadEventData) deserializer.deserialize(new ByteArrayInputStream(payload));
    }

    private static List<Event> readAll(StreamingTransactionPayloadEventData data) {
        final List<Event> events = new ArrayList<>();
        try (TransactionPayloadEventReader reader = data.openEventReader()) {
            readInto(events, reader);
        }
        return events;
    }

    private static void readInto(List<Event> events, TransactionPayloadEventReader reader) {
        Event event;
        while ((event = reader.next()) != null) {
            events.add(event);
        }
    }

    private static void assertTransaction(List<Event> events, int rowCount, int valueLength) {
        assertThat(events).hasSize(rowCount + 2);
        assertThat(events.get(0).getHeader().<EventType> getEventType()).isEqualTo(EventType.TABLE_MAP);
        for (int id = 0; id < rowCount; id++) {
            final WriteRowsEventData insert = events.get(id + 1).getData();
            assertThat(insert.getTableId()).isEqualTo(TABLE_ID);
            assertThat(insert.getRows()).hasSize(1);
            assertThat(insert.getRows().get(0)).containsExactly(id, value(id, valueLength));
        }
        assertThat(events.get(rowCount + 1).getHeader().<EventType> getEventType()).isEqualTo(EventType.XID);
    }

    /**
     * Creates the uncompressed events of a transaction that inserts the given number of rows.
     */
    private static byte[] transaction(int rowCount, int valueLength) throws IOException {
        final ByteArrayOutputStream events = new ByteArrayOutputStream();
        events.write(tableMapEvent());
        for (int id = 0; id < rowCount; id++) {
            events.write(insertEvent(id, value(id, valueLength)));
        }
        events.write(xidEvent());
        return events.toByteArray();
    }

    /**
     * Creates a value that hardly compresses and is the same each time for the same row.
     */
    private static byte[] value(int id, int length) {
        final byte[] value = new byte[length];
        new Random(id).nextBytes(value);
        return value;
    }

    /**
     * Creates the data of a transaction payload event.
     *
     * @param uncompressedSize the uncompressed size to declare in the header, or null to omit the field
     */
    private static byte[] payload(byte[] compressed, Long uncompressedSize) {
        final ByteBuffer buffer = littleEndian(64 + compressed.length);
        // Each header field consists of its type, the length of its value and the value
        buffer.put((byte) TransactionPayloadDeserializer.OTW_PAYLOAD_COMPRESSION_TYPE_FIELD).put((byte) 1).put((byte) 0);
        if (uncompressedSize != null) {
            buffer.put((byte) TransactionPayloadDeserializer.OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD).put((byte) 9)
                    .put(PACKED_LONG).putLong(uncompressedSize);
        }
        buffer.put((byte) TransactionPayloadDeserializer.OTW_PAYLOAD_SIZE_FIELD).put((byte) 9)
                .put(PACKED_LONG).putLong(compressed.length);
        buffer.put((byte) TransactionPayloadDeserializer.OTW_PAYLOAD_HEADER_END_MARK);
        buffer.put(compressed);
        return written(buffer);
    }

    /**
     * Creates the event that describes the table {@code db.t (id INT, value LONGBLOB)}.
     */
    private static byte[] tableMapEvent() {
        final ByteBuffer body = littleEndian(64);
        putTableId(body);
        body.putShort((short) 1); // flags
        body.put((byte) 2).put("db".getBytes(StandardCharsets.US_ASCII)).put((byte) 0);
        body.put((byte) 1).put("t".getBytes(StandardCharsets.US_ASCII)).put((byte) 0);
        body.put((byte) 2).put((byte) TYPE_LONG).put((byte) TYPE_BLOB); // column count and types
        body.put((byte) 1).put((byte) 4); // column metadata, the BLOB has a length of 4 bytes
        body.put((byte) 0b10); // nullable columns
        return event(TABLE_MAP_EVENT, written(body));
    }

    private static byte[] insertEvent(int id, byte[] value) {
        final ByteBuffer body = littleEndian(64 + value.length);
        putTableId(body);
        body.putShort((short) 1); // flags
        body.putShort((short) 2); // length of the extra information, which includes these 2 bytes
        body.put((byte) 2).put((byte) 0b11); // column count and included columns
        body.put((byte) 0); // columns that are null
        body.putInt(id);
        body.putInt(value.length).put(value);
        return event(EXT_WRITE_ROWS_EVENT, written(body));
    }

    private static byte[] xidEvent() {
        return event(XID_EVENT, new byte[8]);
    }

    private static byte[] event(int type, byte[] body) {
        final int length = EVENT_HEADER_LENGTH + body.length;
        return littleEndian(length)
                .putInt(1_700_000_000) // timestamp
                .put((byte) type)
                .putInt(1) // server id
                .putInt(length)
                .putInt(0) // next position
                .putShort((short) 0) // flags
                .put(body)
                .array();
    }

    private static void putTableId(ByteBuffer buffer) {
        // The table id has 6 bytes
        buffer.putInt((int) TABLE_ID).putShort((short) 0);
    }

    private static ByteBuffer littleEndian(int capacity) {
        return ByteBuffer.allocate(capacity).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static byte[] written(ByteBuffer buffer) {
        return Arrays.copyOf(buffer.array(), buffer.position());
    }

    private static byte[] concat(byte[]... parts) throws IOException {
        final ByteArrayOutputStream result = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            result.write(part);
        }
        return result.toByteArray();
    }
}
