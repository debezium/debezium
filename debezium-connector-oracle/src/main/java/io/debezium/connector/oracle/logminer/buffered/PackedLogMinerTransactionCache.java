/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Stream;

import io.debezium.connector.oracle.logminer.buffered.packed.ChunkStore;
import io.debezium.connector.oracle.logminer.buffered.packed.PackedTransactionCache;
import io.debezium.connector.oracle.logminer.buffered.packed.TableDictionary;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;

/**
 * A {@link LogMinerTransactionCache} that keeps transactions and the per-event arrays of their events on the
 * JVM heap, and the sealed payload chunks of the events in a {@link ChunkStore}.
 * <p>
 * The events of a transaction are kept by a {@link PackedTransactionCache} in the {@link OracleEventFormat}:
 * primitive arrays for the fields the partial rollback filter reads, and shared, optionally compressed, chunks
 * for the rest, instead of an object per event. An event's key is its position in the transaction.
 *
 * @author Chris Cranford
 */
public class PackedLogMinerTransactionCache extends AbstractLogMinerTransactionCache {

    private final Map<String, Transaction> transactionsByTransactionId = new HashMap<>();
    private final PackedTransactionCache<LogMinerRedoEvent, OracleEventFormat> events;

    // Shared by the event formats of the cache's transactions
    private final TableDictionary tables = new TableDictionary();
    private final OraclePayloadCodec codec = new OraclePayloadCodec();

    /**
     * Creates the packed transaction cache.
     *
     * @param store the store that keeps the sealed payload chunks
     * @param chunkSize the capacity of a payload chunk in bytes
     * @param growthMax the most positions a transaction's per-event arrays grow by at a time
     * @param compression whether a payload chunk is compressed when it is sealed
     */
    public PackedLogMinerTransactionCache(ChunkStore store, int chunkSize, int growthMax, boolean compression) {
        this.events = new PackedTransactionCache<>(store, chunkSize, growthMax, compression);
    }

    @Override
    public Transaction getTransaction(String transactionId) {
        return transactionsByTransactionId.get(transactionId);
    }

    @Override
    public void addTransaction(Transaction transaction) {
        transactionsByTransactionId.put(transaction.getTransactionId(), transaction);
    }

    @Override
    public void removeTransaction(Transaction transaction) {
        transactionsByTransactionId.remove(transaction.getTransactionId());
    }

    @Override
    public boolean containsTransaction(String transactionId) {
        return transactionsByTransactionId.containsKey(transactionId);
    }

    @Override
    public boolean isEmpty() {
        return transactionsByTransactionId.isEmpty();
    }

    @Override
    public int getTransactionCount() {
        return transactionsByTransactionId.size();
    }

    @Override
    public <R> R streamTransactionsAndReturn(Function<Stream<Transaction>, R> consumer) {
        return consumer.apply(transactionsByTransactionId.values().stream());
    }

    @Override
    public void transactions(Consumer<Stream<Transaction>> consumer) {
        consumer.accept(transactionsByTransactionId.values().stream());
    }

    @Override
    public void eventKeys(Consumer<Stream<String>> consumer) {
        final List<String> keys = new ArrayList<>();
        events.forEachTransaction((transactionId, count) -> {
            for (int id = 0; id < count; id++) {
                keys.add(transactionId + "-" + id);
            }
        });
        consumer.accept(keys.stream());
    }

    @Override
    public void forEachEvent(Transaction transaction, InterruptiblePredicate<LogMinerEvent> predicate) throws InterruptedException {
        forEachEventFiltered(transaction, position -> true, predicate);
    }

    @Override
    public void forEachEventFiltered(Transaction transaction, IntPredicate positionFilter, InterruptiblePredicate<LogMinerEvent> predicate)
            throws InterruptedException {
        events.forEach(transaction.getTransactionId(), positionFilter, predicate::test);
    }

    @Override
    public Transaction getAndRemoveTransaction(String transactionId) {
        return transactionsByTransactionId.remove(transactionId);
    }

    @Override
    public LogMinerEvent getTransactionEvent(Transaction transaction, int eventKey) {
        return events.get(transaction.getTransactionId(), eventKey);
    }

    @Override
    public EventMetadataColumns getEventMetadata(Transaction transaction) {
        final OracleEventFormat format = events.format(transaction.getTransactionId());
        return format == null ? null : format.metadata();
    }

    @Override
    public void addTransactionEvent(Transaction transaction, int eventKey, LogMinerEvent event) {
        final int count = events.count(transaction.getTransactionId());
        if (eventKey < count) {
            // Already stored, as containsTransactionEvent reports by position
            return;
        }
        if (eventKey > count) {
            throw new IllegalArgumentException("Event key " + eventKey + " is not the next position of transaction " + transaction.getTransactionId());
        }
        super.addTransactionEvent(transaction, eventKey, event);
        events.append(transaction.getTransactionId(),
                () -> new OracleEventFormat(transaction.getStartScn(), tables, codec, events.getGrowthMax()),
                (LogMinerRedoEvent) event);
        transactionEvents++;
    }

    @Override
    public void removeTransactionEvents(Transaction transaction) {
        super.removeTransactionEvents(transaction);
        transactionEvents -= events.remove(transaction.getTransactionId());
    }

    @Override
    public boolean containsTransactionEvent(Transaction transaction, int eventKey) {
        // Positions are never reused, so an event is present when its position was assigned
        return events.count(transaction.getTransactionId()) > eventKey;
    }

    @Override
    public int getTransactionEventCount(Transaction transaction) {
        return events.count(transaction.getTransactionId());
    }

    @Override
    public void clear() {
        super.clear();
        transactionsByTransactionId.clear();
        events.clear();
        tables.clear();
        transactionEvents = 0;
    }

    @Override
    public Optional<ScnDetails> getEldestTransactionScnDetailsInCache() {
        // Called for every commit, so a plain loop over the transactions is used rather than a stream
        Transaction eldest = null;
        for (Transaction transaction : transactionsByTransactionId.values()) {
            if (eldest == null || compareTransactionScnDetails(transaction, eldest) < 0) {
                eldest = transaction;
            }
        }
        return eldest == null ? Optional.empty() : Optional.of(new ScnDetails(eldest.getStartScn(), eldest.getChangeTime()));
    }

    @Override
    public void syncTransaction(Transaction transaction) {
        // Changing the heap instance is sufficient, therefore this is a no-op
    }
}
