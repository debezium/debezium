/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.sink;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.sink.SinkConnectorConfig.BufferMode;
import io.debezium.sink.SinkConnectorConfig.PrimaryKeyMode;

class SinkConnectorConfigTest {

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(BufferMode.class)
    void bufferModeShouldParseValuesWithSurroundingWhitespace(BufferMode mode) {
        assertThat(BufferMode.parse(" " + mode.getValue() + " ")).isEqualTo(mode);
        assertThat(BufferMode.parse("\t" + mode.getValue() + "\n")).isEqualTo(mode);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void bufferModeShouldDefaultToDeduplicationForMissingValue(String value) {
        assertThat(BufferMode.parse(value)).isEqualTo(BufferMode.DEDUPLICATION);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(BufferMode.class)
    void bufferModeFieldShouldAcceptEveryBufferMode(BufferMode mode) {
        List<String> problems = new ArrayList<>();
        Configuration config = Configuration.create().with(SinkConnectorConfig.BUFFER_MODE, mode.getValue()).build();

        assertThat(SinkConnectorConfig.BUFFER_MODE_FIELD.validate(config, (field, value, problem) -> problems.add(problem))).isTrue();
        assertThat(problems).isEmpty();
        assertThat(BufferMode.parse(config.getString(SinkConnectorConfig.BUFFER_MODE_FIELD))).isEqualTo(mode);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(BufferMode.class)
    void bufferModeFieldValidationAndParsingShouldAgreeOnPaddedValues(BufferMode mode) {
        List<String> problems = new ArrayList<>();
        Configuration config = Configuration.create().with(SinkConnectorConfig.BUFFER_MODE, "  " + mode.getValue() + " ").build();

        assertThat(SinkConnectorConfig.BUFFER_MODE_FIELD.validate(config, (field, value, problem) -> problems.add(problem))).isTrue();
        assertThat(problems).isEmpty();
        assertThat(BufferMode.parse(config.getString(SinkConnectorConfig.BUFFER_MODE_FIELD))).isEqualTo(mode);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(PrimaryKeyMode.class)
    void primaryKeyModeShouldParseValuesWithSurroundingWhitespace(PrimaryKeyMode mode) {
        assertThat(PrimaryKeyMode.parse(" " + mode.getValue() + " ")).isEqualTo(mode);
        assertThat(PrimaryKeyMode.parse("\t" + mode.getValue() + "\n")).isEqualTo(mode);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void primaryKeyModeShouldDefaultToRecordKeyForMissingValue(String value) {
        assertThat(PrimaryKeyMode.parse(value)).isEqualTo(PrimaryKeyMode.RECORD_KEY);
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(PrimaryKeyMode.class)
    void primaryKeyModeFieldValidationAndParsingShouldAgreeOnPaddedValues(PrimaryKeyMode mode) {
        List<String> problems = new ArrayList<>();
        Configuration config = Configuration.create().with(SinkConnectorConfig.PRIMARY_KEY_MODE, "  " + mode.getValue() + " ").build();

        assertThat(SinkConnectorConfig.PRIMARY_KEY_MODE_FIELD.validate(config, (field, value, problem) -> problems.add(problem))).isTrue();
        assertThat(problems).isEmpty();
        assertThat(PrimaryKeyMode.parse(config.getString(SinkConnectorConfig.PRIMARY_KEY_MODE_FIELD))).isEqualTo(mode);
    }

    @FixFor("debezium/dbz#1306")
    @Test
    void deleteEnabledValidationShouldRejectPaddedNonePrimaryKeyMode() {
        Configuration config = Configuration.create()
                .with(SinkConnectorConfig.DELETE_ENABLED, "true")
                .with(SinkConnectorConfig.PRIMARY_KEY_MODE, " none ")
                .build();

        assertThat(SinkConnectorConfig.DELETE_ENABLED_FIELD.validate(config, (field, value, problem) -> {
        })).isFalse();
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(value = PrimaryKeyMode.class, names = { "RECORD_KEY", "RECORD_VALUE", "RECORD_HEADER" })
    void deleteEnabledValidationShouldAcceptPrimaryKeyModesThatIdentifyTheTarget(PrimaryKeyMode mode) {
        assertThat(isDeleteEnabledValid(true, mode)).isTrue();
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(value = PrimaryKeyMode.class, names = { "NONE", "KAFKA" })
    void deleteEnabledValidationShouldRejectPrimaryKeyModesThatCannotIdentifyTheTarget(PrimaryKeyMode mode) {
        assertThat(isDeleteEnabledValid(true, mode)).isFalse();
    }

    @FixFor("debezium/dbz#1306")
    @ParameterizedTest
    @EnumSource(PrimaryKeyMode.class)
    void deleteDisabledShouldAcceptEveryPrimaryKeyMode(PrimaryKeyMode mode) {
        assertThat(isDeleteEnabledValid(false, mode)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 500 })
    void batchSizeFieldShouldAcceptPositiveValues(int batchSize) {
        assertThat(isBatchSizeValid(batchSize)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, -1 })
    void batchSizeFieldShouldRejectNonPositiveValues(int batchSize) {
        assertThat(isBatchSizeValid(batchSize)).isFalse();
    }

    private static boolean isBatchSizeValid(int batchSize) {
        Configuration config = Configuration.create()
                .with(SinkConnectorConfig.BATCH_SIZE, batchSize)
                .build();
        return SinkConnectorConfig.BATCH_SIZE_FIELD.validate(config, (field, value, problem) -> {
        });
    }

    private static boolean isDeleteEnabledValid(boolean deleteEnabled, PrimaryKeyMode mode) {
        Configuration config = Configuration.create()
                .with(SinkConnectorConfig.DELETE_ENABLED, String.valueOf(deleteEnabled))
                .with(SinkConnectorConfig.PRIMARY_KEY_MODE, mode.getValue())
                .build();
        return SinkConnectorConfig.DELETE_ENABLED_FIELD.validate(config, (field, value, problem) -> {
        });
    }
}
