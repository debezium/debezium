/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.oracle.logminer.events;

import io.debezium.connector.oracle.logminer.parser.LogMinerDmlEntry;

public class TruncateEvent extends DmlEvent {
    public TruncateEvent(LogMinerEventRow row, LogMinerDmlEntry dmlEntry) {
        super(row, dmlEntry);
    }

}
