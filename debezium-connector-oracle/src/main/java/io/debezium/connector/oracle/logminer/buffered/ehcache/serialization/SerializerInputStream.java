/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.ehcache.serialization;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import io.debezium.connector.oracle.Scn;
import io.debezium.relational.TableId;

/**
 * A reader implementation enabling the reading of data from an {@link InputStream}.
 *
 * @author Chris Cranford
 */
public class SerializerInputStream implements AutoCloseable {

    private final DataInputStream delegate;

    public SerializerInputStream(InputStream inputStream) {
        this.delegate = new DataInputStream(inputStream);
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }

    /**
     * Reads an Oracle SCN value from the stream.
     *
     * @return the read SCN value or {@link Scn#NULL} if null
     * @throws IOException when a read operation fails
     */
    public Scn readScn() throws IOException {
        final String value = readString();
        return value == null ? Scn.NULL : Scn.valueOf(value);
    }

    /**
     * Reads a Debezium {@link TableId} from the stream.
     *
     * @return the table id, may be {@code null}
     * @throws IOException when a read operation fails
     */
    public TableId readTableId() throws IOException {
        final String value = readString();
        return value == null ? null : TableId.parse(value);
    }

    /**
     * Read an {@link Instant} from the stream.
     *
     * @return the read instant value, never {@code null}
     * @throws IOException when a read operation fails
     */
    public Instant readInstant() throws IOException {
        return Instant.parse(readString());
    }

    /**
     * Read an integer value from the stream.
     *
     * @return the integer value
     * @throws IOException when a read operation fails
     */
    public int readInt() throws IOException {
        return delegate.readInt();
    }

    /**
     * Read a long value from the stream.
     *
     * @return the long value
     * @throws IOException when a read operation fails
     */
    public long readLong() throws IOException {
        return delegate.readLong();
    }

    /**
     * Read a boolean value from the stream.
     *
     * @return the boolean value
     * @throws IOException when a read operation fails
     */
    public boolean readBoolean() throws IOException {
        return delegate.readBoolean();
    }

    /**
     * Read a string value written by {@link SerializerOutputStream#writeString(String)}.
     *
     * @return the string value or {@code null} when null
     * @throws IOException when a read operation fails
     */
    public String readString() throws IOException {
        final int length = readUnsignedVarInt();
        if (length == 0) {
            return null;
        }
        final byte[] bytes = new byte[length - 1];
        delegate.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Read an unsigned variable-length integer written by {@link SerializerOutputStream}, stored as groups of
     * 7 bits with the lowest group first, where the high bit of each byte is set when another byte follows.
     * An {@code int} needs at most 5 bytes.
     *
     * @return the integer value
     * @throws IOException when a read operation fails, or when the value does not end within 5 bytes
     */
    private int readUnsignedVarInt() throws IOException {
        int value = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            final int b = delegate.readUnsignedByte();
            value |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
        }
        throw new IOException("Malformed string length in the serialized stream");
    }
}
