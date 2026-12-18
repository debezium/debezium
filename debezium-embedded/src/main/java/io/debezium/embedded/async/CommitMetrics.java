/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;

import io.debezium.DebeziumException;
import io.debezium.pipeline.JmxUtils;
import io.debezium.util.Sanitizer;

/**
 * The {@link CommitMetricsMXBean} of an engine, updated by {@link CommitParticipants} while it holds the commit lock.
 */
final class CommitMetrics implements CommitMetricsMXBean {

    private final AtomicLong commits = new AtomicLong();
    private final AtomicLong abortedCommits = new AtomicLong();
    private final AtomicLong lastCommitId = new AtomicLong();
    private final AtomicLong lastCommitMillis = new AtomicLong(-1);
    private final AtomicLong lastCommitDurationMillis = new AtomicLong(-1);
    private final Supplier<Boolean> commitsStopped;
    private long commitStartNanos;
    private ObjectName name;

    CommitMetrics(Supplier<Boolean> commitsStopped) {
        this.commitsStopped = commitsStopped;
    }

    void commitStarted() {
        commitStartNanos = System.nanoTime();
    }

    void commitStored(long commitId) {
        lastCommitDurationMillis.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - commitStartNanos));
        lastCommitMillis.set(System.currentTimeMillis());
        lastCommitId.set(commitId);
        commits.incrementAndGet();
    }

    void commitAborted() {
        abortedCommits.incrementAndGet();
    }

    synchronized void register(String engineName) {
        try {
            name = new ObjectName("debezium.engine:type=engine-metrics,context=commits,engine=" + Sanitizer.jmxSanitize(engineName));
        }
        catch (MalformedObjectNameException e) {
            throw new DebeziumException("Invalid name of the commit metrics of the engine " + engineName, e);
        }
        JmxUtils.registerMXBean(name, this);
    }

    synchronized void unregister() {
        if (name != null) {
            JmxUtils.unregisterMXBean(name);
            name = null;
        }
    }

    @Override
    public long getNumberOfCommits() {
        return commits.get();
    }

    @Override
    public long getNumberOfAbortedCommits() {
        return abortedCommits.get();
    }

    @Override
    public long getLastCommitId() {
        return lastCommitId.get();
    }

    @Override
    public long getMilliSecondsSinceLastCommit() {
        final long last = lastCommitMillis.get();
        return last < 0 ? -1 : System.currentTimeMillis() - last;
    }

    @Override
    public long getLastCommitDurationInMilliseconds() {
        return lastCommitDurationMillis.get();
    }

    @Override
    public boolean isCommitsStopped() {
        return commitsStopped.get();
    }
}
