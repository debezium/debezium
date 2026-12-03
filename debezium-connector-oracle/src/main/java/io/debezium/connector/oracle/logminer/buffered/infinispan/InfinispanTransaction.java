/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.infinispan;

import java.time.Instant;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.memory.MemoryTransaction;

/**
 * A transaction buffered with Infinispan. Transactions are kept on the heap, like those of the memory buffer;
 * only the sealed payload chunks of their events are stored in Infinispan.
 *
 * @author Chris Cranford
 */
public class InfinispanTransaction extends MemoryTransaction {

    public InfinispanTransaction(String transactionId, Scn startScn, Instant changeTime, String userName, Integer redoThreadId, String clientId) {
        super(transactionId, startScn, changeTime, userName, redoThreadId, clientId);
    }
}
