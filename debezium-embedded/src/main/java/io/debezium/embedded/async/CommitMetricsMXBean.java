/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

/**
 * The metrics of the offset commits of an engine with commit participants, registered as
 * {@code debezium.engine:type=engine-metrics,context=commits,engine=<engine name>}.
 */
public interface CommitMetricsMXBean {

    /**
     * @return the number of commits that stored the offsets
     */
    long getNumberOfCommits();

    /**
     * @return the number of commits that failed once the engine began to prepare the participants, including a failed
     *         {@code prepare}
     */
    long getNumberOfAbortedCommits();

    /**
     * @return the number of the last commit that stored the offsets, or 0 if there was none
     */
    long getLastCommitId();

    /**
     * @return the time since the last commit that stored the offsets, in milliseconds, or -1 if there was none
     */
    long getMilliSecondsSinceLastCommit();

    /**
     * @return how long the last commit that stored the offsets took, from the preparation of the participants until they were
     *         told that the offsets are stored, in milliseconds, or -1 if there was none; it includes the commit of the source
     *         task
     */
    long getLastCommitDurationInMilliseconds();

    /**
     * @return {@code true} if a commit with a transactional participant failed, after which the engine makes no more commits
     */
    boolean isCommitsStopped();
}
