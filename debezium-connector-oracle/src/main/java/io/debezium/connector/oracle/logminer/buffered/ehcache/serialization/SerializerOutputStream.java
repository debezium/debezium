/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.ehcache.serialization;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;

import io.debezium.connector.oracle.Scn;
import io.debezium.relational.TableId;

/**
 * @author Chris Cranford
 */
public class SerializerOutputStream implements AutoCloseable {

    private final DataOutputStream delegate;

    public SerializerOutputStream(OutputStream outputStream) {
        this.delegate = new DataOutputStream(outputStream);
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }

    /**
     * Writes an Oracle SCN value to the stream.
     *
     * @param scn the SCN value
     * @throws IOException when a write operation fails
     */
    public void writeScn(Scn scn) throws IOException {
        writeString(scn == null || scn.isNull() ? null : scn.toString());
    }

    /**
     * Writes a {@link TableId} to the stream.
     *
     * @param tableId the table id, may be {@code null}
     * @throws IOException when a write operation fails
     */
    public void writeTableId(TableId tableId) throws IOException {
        writeString(tableId == null ? null : tableId.toDoubleQuotedString());
    }

    /**
     * Writes an {@link Instant} to the stream.
     * @param instant the instant to be written, should not be {@code null}
     * @throws IOException when a write operation fails
     */
    public void writeInstant(Instant instant) throws IOException {
        Objects.requireNonNull(instant);
        writeString(instant.toString());
    }

    /**
     * Write an integer value to the stream.
     *
     * @param value the integer value to write
     * @throws IOException when a write operation fails
     */
    public void writeInt(int value) throws IOException {
        delegate.writeInt(value);
    }

    /**
     * Write a long value to the stream.
     *
     * @param value the long value to write
     * @throws IOException when a write operation fails
     */
    public void writeLong(long value) throws IOException {
        delegate.writeLong(value);
    }

    /**
     * Write a boolean value to the stream.
     *
     * @param value the boolean value to write
     * @throws IOException when a write operation fails
     */
    public void writeBoolean(boolean value) throws IOException {
        delegate.writeBoolean(value);
    }

    /**
     * Write a string value of any length to the stream. The value is written as its UTF-8 byte count plus one
     * as an unsigned varint, where {@code 0} denotes {@code null}, followed by the UTF-8 bytes.
     *
     * @param value the string value to write, can be {@code null}
     * @throws IOException when a write operation fails
     */
    public void writeString(String value) throws IOException {
        if (value == null) {
            writeUnsignedVarInt(0);
        }
        else {
            final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            writeUnsignedVarInt(bytes.length + 1);
            delegate.write(bytes);
        }
    }

    /**
     * Write an unsigned variable-length integer as groups of 7 bits with the lowest group first, where the high
     * bit of each byte is set when another byte follows. Values below 128 need 1 byte, and an {@code int} at most 5.
     *
     * @param value the integer value to write, treated as unsigned
     * @throws IOException when a write operation fails
     */
    private void writeUnsignedVarInt(int value) throws IOException {
        while ((value & ~0x7F) != 0) {
            delegate.writeByte((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        delegate.writeByte(value);
    }
}
