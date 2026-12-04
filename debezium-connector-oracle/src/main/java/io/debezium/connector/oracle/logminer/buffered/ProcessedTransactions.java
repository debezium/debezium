/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import io.debezium.annotation.VisibleForTesting;
import io.debezium.connector.oracle.Scn;

/**
 * The transactions that recently committed or rolled back, so that their rows are skipped when a re-read mines
 * them again, kept on the heap without an object per transaction.
 * <p>
 * A transaction id is 16 hexadecimal characters, which are packed into a {@code long} and kept in an open-addressing
 * set; an id in any other form is kept as a string. The ids are also queued in the order they were added, with the
 * SCN at which the transaction ended as a signed offset from an anchor SCN, so that the transactions that ended
 * before a given SCN are removed from the head of the queue, and so that the oldest are removed first when the
 * optional cap is reached.
 * <p>
 * Forgetting a transaction never affects correctness: the commit SCN that the offsets track per redo thread
 * recognizes its commit when it is mined again, and the rows buffered again for it are discarded.
 *
 * @author Chris Cranford
 */
public final class ProcessedTransactions {

    private static final int TRANSACTION_ID_LENGTH = 16;
    private static final int INITIAL_CAPACITY = 16;

    private final int max;

    // The packed ids, in an open-addressing set with linear probing
    private long[] keys = new long[INITIAL_CAPACITY];
    private boolean[] occupied = new boolean[INITIAL_CAPACITY];
    private int packedCount;

    // The ids that are not in the packed form
    private final Set<String> unpacked = new HashSet<>();

    // The ids in the order they were added, as a ring
    private long[] queueKey = new long[INITIAL_CAPACITY];
    private String[] queueUnpacked = new String[INITIAL_CAPACITY];
    private long[] queueScnOffset = new long[INITIAL_CAPACITY];
    private int head;
    private int size;

    // The SCN the queued SCNs are stored relative to; the BigInteger form is only used when it does not fit a long
    private long anchor;
    private BigInteger anchorBig;

    /**
     * @param max the most transactions to remember, {@code 0} for no cap
     */
    public ProcessedTransactions(int max) {
        this.max = max;
    }

    /**
     * @return whether the transaction is remembered as processed
     */
    public boolean contains(String transactionId) {
        if (isPackable(transactionId)) {
            return slotOf(pack(transactionId)) >= 0;
        }
        return unpacked.contains(transactionId);
    }

    /**
     * Remembers a transaction as processed, forgetting the oldest one first when the cap is reached. A transaction
     * that is already remembered keeps its place.
     *
     * @param transactionId the transaction
     * @param endScn the SCN at which the transaction committed or rolled back, should not be {@code null}
     */
    public void add(String transactionId, Scn endScn) {
        if (contains(transactionId)) {
            return;
        }

        if (max > 0 && size == max) {
            removeOldest();
        }

        if (size == 0) {
            setAnchor(endScn);
        }

        final boolean packable = isPackable(transactionId);
        final long key = packable ? pack(transactionId) : 0L;
        if (packable) {
            insert(key);
        }
        else {
            unpacked.add(transactionId);
        }

        if (size == queueKey.length) {
            resizeQueue(queueKey.length * 2);
        }

        final int tail = (head + size) % queueKey.length;
        queueKey[tail] = key;
        queueUnpacked[tail] = packable ? null : transactionId;
        queueScnOffset[tail] = offsetOf(endScn);
        size++;
    }

    /**
     * Forgets the transactions at the head of the queue that ended before the given SCN. Transactions are queued in
     * the order they ended, so this forgets every transaction that ended before it, except one added out of that
     * order, which is forgotten once it reaches the head.
     *
     * @param scn the SCN, should not be {@code null}
     */
    public void removeBefore(Scn scn) {
        if (size == 0) {
            return;
        }

        final long threshold = offsetOf(scn);
        while (size > 0 && queueScnOffset[head] < threshold) {
            removeOldest();
        }
        shrinkIfSparse();
    }

    /**
     * @return the number of transactions remembered
     */
    public int size() {
        return size;
    }

    /**
     * Forgets every transaction.
     */
    public void clear() {
        Arrays.fill(occupied, false);
        packedCount = 0;
        unpacked.clear();
        Arrays.fill(queueUnpacked, null);
        head = 0;
        size = 0;
    }

    private void removeOldest() {
        final String unpackedId = queueUnpacked[head];
        if (unpackedId != null) {
            unpacked.remove(unpackedId);
            queueUnpacked[head] = null;
        }
        else {
            delete(queueKey[head]);
        }
        head = (head + 1) % queueKey.length;
        size--;
    }

    /**
     * Gives back the memory of a burst once most of it is forgotten, such as after a long-running transaction stops
     * holding the read position back. The queue is halved while it is less than a quarter full and the set while it
     * is less than an eighth full, so both have room to grow again before they would be resized.
     */
    private void shrinkIfSparse() {
        int queueCapacity = queueKey.length;
        while (queueCapacity > INITIAL_CAPACITY && size * 4 < queueCapacity) {
            queueCapacity /= 2;
        }
        if (queueCapacity != queueKey.length) {
            resizeQueue(queueCapacity);
        }

        int setCapacity = keys.length;
        while (setCapacity > INITIAL_CAPACITY && packedCount * 8 < setCapacity) {
            setCapacity /= 2;
        }
        if (setCapacity != keys.length) {
            rehash(setCapacity);
        }
    }

    private void resizeQueue(int capacity) {
        final long[] keyCopy = new long[capacity];
        final String[] unpackedCopy = new String[capacity];
        final long[] offsetCopy = new long[capacity];
        for (int i = 0; i < size; i++) {
            final int from = (head + i) % queueKey.length;
            keyCopy[i] = queueKey[from];
            unpackedCopy[i] = queueUnpacked[from];
            offsetCopy[i] = queueScnOffset[from];
        }
        queueKey = keyCopy;
        queueUnpacked = unpackedCopy;
        queueScnOffset = offsetCopy;
        head = 0;
    }

    @VisibleForTesting
    int queueCapacity() {
        return queueKey.length;
    }

    @VisibleForTesting
    int setCapacity() {
        return keys.length;
    }

    private void setAnchor(Scn scn) {
        final BigInteger value = scn.asBigInteger();
        if (value.bitLength() < 64) {
            anchor = value.longValue();
            anchorBig = null;
        }
        else {
            anchor = 0L;
            anchorBig = value;
        }
    }

    private long offsetOf(Scn scn) {
        final BigInteger value = scn.asBigInteger();
        if (anchorBig == null && value.bitLength() < 64) {
            return Math.subtractExact(value.longValue(), anchor);
        }
        // Only reached for SCNs beyond 63 bits; longValueExact fails only when the span itself exceeds 63 bits
        return value.subtract(anchorBig == null ? BigInteger.valueOf(anchor) : anchorBig).longValueExact();
    }

    private static boolean isPackable(String transactionId) {
        if (transactionId == null || transactionId.length() != TRANSACTION_ID_LENGTH) {
            return false;
        }
        for (int i = 0; i < TRANSACTION_ID_LENGTH; i++) {
            if (Character.digit(transactionId.charAt(i), 16) < 0) {
                return false;
            }
        }
        return true;
    }

    private static long pack(String transactionId) {
        long value = 0L;
        for (int i = 0; i < TRANSACTION_ID_LENGTH; i++) {
            value = (value << 4) | Character.digit(transactionId.charAt(i), 16);
        }
        return value;
    }

    private int home(long key) {
        final long hash = key * 0x9E3779B97F4A7C15L;
        return (int) (hash ^ (hash >>> 32)) & (keys.length - 1);
    }

    private int slotOf(long key) {
        for (int slot = home(key); occupied[slot]; slot = (slot + 1) & (keys.length - 1)) {
            if (keys[slot] == key) {
                return slot;
            }
        }
        return -1;
    }

    private void insert(long key) {
        if ((packedCount + 1) * 4 > keys.length * 3) {
            rehash(keys.length * 2);
        }
        int slot = home(key);
        while (occupied[slot]) {
            slot = (slot + 1) & (keys.length - 1);
        }
        keys[slot] = key;
        occupied[slot] = true;
        packedCount++;
    }

    private void delete(long key) {
        int slot = slotOf(key);
        if (slot < 0) {
            return;
        }
        occupied[slot] = false;
        packedCount--;

        // Shift back the keys that follow in the same run, so that every key stays reachable from its home slot
        final int mask = keys.length - 1;
        for (int next = (slot + 1) & mask; occupied[next]; next = (next + 1) & mask) {
            final int nextHome = home(keys[next]);
            final boolean between = slot <= next ? (slot < nextHome && nextHome <= next) : (slot < nextHome || nextHome <= next);
            if (!between) {
                keys[slot] = keys[next];
                occupied[slot] = true;
                occupied[next] = false;
                slot = next;
            }
        }
    }

    private void rehash(int capacity) {
        final long[] oldKeys = keys;
        final boolean[] oldOccupied = occupied;
        keys = new long[capacity];
        occupied = new boolean[capacity];
        packedCount = 0;
        for (int i = 0; i < oldKeys.length; i++) {
            if (oldOccupied[i]) {
                insert(oldKeys[i]);
            }
        }
    }
}
