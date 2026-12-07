/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.nio.ByteBuffer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Compresses a {@link PayloadChunk} when it is sealed and restores it when it is read.
 *
 * @author Chris Cranford
 */
public interface ChunkCompressor {

    Logger LOGGER = LoggerFactory.getLogger(ChunkCompressor.class);

    /**
     * The compressor that leaves a chunk as it is, without copying it.
     */
    ChunkCompressor NONE = new ChunkCompressor() {
        @Override
        public ByteBuffer compress(byte[] data, int length) {
            return ByteBuffer.wrap(data, 0, length);
        }

        @Override
        public byte[] decompress(byte[] compressed, int length) {
            return compressed;
        }
    };

    /**
     * @param data the chunk's buffer
     * @param length the number of bytes in use at the start of the buffer
     * @return a buffer over the array to store, which may be {@code data} itself, whose remaining bytes from
     *         the start of the array are the ones to store
     */
    ByteBuffer compress(byte[] data, int length);

    /**
     * @param compressed an array that starts with the bytes {@link #compress} returned
     * @param length the number of bytes before compression
     * @return an array that starts with the {@code length} restored bytes
     */
    byte[] decompress(byte[] compressed, int length);

    /**
     * The LZ4 compressor, which Kafka clients bring along, or {@link #NONE} with a warning when it cannot be
     * loaded, for example when its classes are not on the classpath, in which case chunks stay uncompressed.
     */
    static ChunkCompressor lz4() {
        try {
            return new Lz4ChunkCompressor();
        }
        catch (LinkageError | RuntimeException e) {
            LOGGER.warn("LZ4 cannot be loaded; the transaction buffer stores its payload chunks uncompressed.", e);
            return NONE;
        }
    }
}
