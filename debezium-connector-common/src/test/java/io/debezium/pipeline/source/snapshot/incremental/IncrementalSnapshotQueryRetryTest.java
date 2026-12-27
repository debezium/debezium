/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.source.snapshot.incremental;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.doc.FixFor;
import io.debezium.util.DelayStrategy;

public class IncrementalSnapshotQueryRetryTest {

    private static CommonConnectorConfig config(int maxRetries) {
        final CommonConnectorConfig config = mock(CommonConnectorConfig.class);
        when(config.getIncrementalSnapshotRetryMaxRetries()).thenReturn(maxRetries);
        when(config.getIncrementalSnapshotRetryDelayStrategy()).thenAnswer(invocation -> DelayStrategy.none());
        return config;
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldRetryAQueryThatFailsWithAJdbcError() throws Exception {
        final AtomicInteger calls = new AtomicInteger();

        final String result = AbstractIncrementalSnapshotChangeEventSource.retryOnSqlException(config(2), "query", () -> {
            if (calls.incrementAndGet() < 3) {
                throw new SQLException("transient");
            }
            return "done";
        });

        assertThat(result).isEqualTo("done");
        assertThat(calls).hasValue(3);
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldRethrowTheLastJdbcErrorWhenTheRetriesAreExhausted() {
        final AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> AbstractIncrementalSnapshotChangeEventSource.retryOnSqlException(config(2), "query", () -> {
            throw new SQLException("failure " + calls.incrementAndGet());
        })).isInstanceOf(SQLException.class).hasMessage("failure 3");
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldRunTheQueryOnceWhenTheRetriesAreDisabled() {
        final AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> AbstractIncrementalSnapshotChangeEventSource.retryOnSqlException(config(0), "query", () -> {
            calls.incrementAndGet();
            throw new SQLException("failure");
        })).isInstanceOf(SQLException.class);
        assertThat(calls).hasValue(1);
    }

    @Test
    @FixFor("dbz#1829")
    public void shouldNotRetryAFailureThatIsNotAJdbcError() {
        final AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> AbstractIncrementalSnapshotChangeEventSource.retryOnSqlException(config(2), "query", () -> {
            calls.incrementAndGet();
            throw new IllegalStateException("bug", new SQLException("wrapped"));
        })).isInstanceOf(IllegalStateException.class);
        assertThat(calls).hasValue(1);
    }
}
