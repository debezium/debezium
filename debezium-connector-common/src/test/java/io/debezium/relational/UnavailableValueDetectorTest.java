/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.relational;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Test;

import io.debezium.data.Uuid;
import io.debezium.doc.FixFor;

public class UnavailableValueDetectorTest {

    private static final byte[] PLACEHOLDER = "__debezium_unavailable_value".getBytes(StandardCharsets.UTF_8);
    private static final String PLACEHOLDER_UUID = UUID.nameUUIDFromBytes(PLACEHOLDER).toString();

    private final UnavailableValueDetector detector = new UnavailableValueDetector(PLACEHOLDER);

    @Test
    @FixFor("debezium/dbz#3362")
    public void shouldDetectUnavailableUuidArray() {
        final Field field = new Field("ids", 0, SchemaBuilder.array(Uuid.builder().optional().build()).optional().build());

        assertThat(detector.isUnavailable(field, List.of(PLACEHOLDER_UUID))).isTrue();
        assertThat(detector.isUnavailable(field, List.of(UUID.randomUUID().toString()))).isFalse();
        assertThat(detector.isUnavailable(field, List.of())).isFalse();
        assertThat(detector.isUnavailable(field, null)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#3362")
    public void shouldNotTreatPlaceholderUuidAsUnavailableInTextArray() {
        final Field field = new Field("texts", 0, SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().build());

        assertThat(detector.isUnavailable(field, List.of(PLACEHOLDER_UUID))).isFalse();
    }
}
