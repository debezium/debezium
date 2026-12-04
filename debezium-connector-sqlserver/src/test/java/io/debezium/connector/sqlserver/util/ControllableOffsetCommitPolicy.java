/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver.util;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import io.debezium.engine.spi.OffsetCommitPolicy;

/**
 * An {@link OffsetCommitPolicy} for tests that need to control when the embedded engine commits the offsets.
 * <p>
 * Unlike a time based policy, this one lets the test decide the exact moment of the commit, for example to
 * make sure a commit happens while a blocking snapshot is filling the change event queue.
 */
public class ControllableOffsetCommitPolicy implements OffsetCommitPolicy {

    private static final AtomicBoolean COMMIT_ENABLED = new AtomicBoolean(false);

    public ControllableOffsetCommitPolicy(Properties properties) {
    }

    public static void enable() {
        COMMIT_ENABLED.set(true);
    }

    public static void disable() {
        COMMIT_ENABLED.set(false);
    }

    @Override
    public boolean performCommit(long numberOfMessagesSinceLastCommit, Duration timeSinceLastCommit) {
        return COMMIT_ENABLED.get();
    }
}
