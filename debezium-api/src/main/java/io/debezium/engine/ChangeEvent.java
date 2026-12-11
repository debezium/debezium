/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.engine;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * A data change event with key, value, and headers.
 *
 * @param <K>
 * @param <V>
 */
public interface ChangeEvent<K, V> {

    K key();

    V value();

    default <H> List<Header<H>> headers() {
        return Collections.emptyList();
    }

    /**
     * @return A name of the logical destination for which the event is intended
     */
    String destination();

    /**
     * @return The partition number for the event. Can be null.
     */
    Integer partition();

    /**
     * @return the position of the event in the source, which stays the same when the connector sends the event again after a
     *         restart, so that a consumer can recognize the events it already processed. Connectors that support it tell it for
     *         the streaming events when {@code event.position.enabled} is set. Empty for the other events, and for an event whose
     *         {@code __debezium.event.position} header a transformation removed. The value is opaque: compare it only for
     *         equality.
     */
    default Optional<String> eventPosition() {
        return Optional.empty();
    }
}
