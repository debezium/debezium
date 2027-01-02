/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.transforms;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.catchThrowable;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.data.Envelope;
import io.debezium.data.VerifyRecord;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.NanoTimestamp;
import io.debezium.time.Timestamp;
import io.debezium.time.ZonedTime;
import io.debezium.time.ZonedTimestamp;

public class TimezoneConverterTest {
    private final TimezoneConverter<SourceRecord> converter = new TimezoneConverter();
    protected final Schema sourceSchema = SchemaBuilder.struct().optional()
            .field("table", Schema.STRING_SCHEMA)
            .field("lsn", Schema.INT32_SCHEMA)
            .field("ts_ms", Schema.OPTIONAL_INT64_SCHEMA)
            .field("ts_us", Schema.OPTIONAL_INT64_SCHEMA)
            .field("ts_ns", Schema.OPTIONAL_INT64_SCHEMA)
            .field("random", Schema.OPTIONAL_INT64_SCHEMA)
            .build();
    protected final Schema recordSchema = SchemaBuilder.struct().optional()
            .field("id", Schema.INT8_SCHEMA)
            .field("name", Schema.STRING_SCHEMA)
            .field("order_date", io.debezium.time.Date.builder().optional().build())
            .field("ship_date", io.debezium.time.Date.builder().optional().build())
            .field("order_date_micros", MicroTimestamp.builder().optional().build())
            .field("order_date_nanos", NanoTimestamp.builder().optional().build())
            .field("order_date_timestamp", Timestamp.builder().optional().build())
            .field("order_date_zoned_timestamp", ZonedTimestamp.builder().optional().build())
            .field("shipping_date_zoned_timestamp", ZonedTimestamp.builder().optional().build())
            .field("order_date_zoned_time", ZonedTime.builder().optional().build())
            .field("order_date_kc_timestamp", org.apache.kafka.connect.data.Timestamp.builder().optional().build())
            .build();

    @Test
    public void testMultipleDebeziumTimestamps() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Srikanth");
        before.put("order_date_micros", 1529507596945104L);
        before.put("order_date_nanos", 1531481025340000104L);
        before.put("order_date_timestamp", 1514908810123L);
        before.put("order_date_zoned_timestamp", "2018-01-02T11:15:30.123456789+00:00");
        before.put("order_date_zoned_time", "11:15:30.123456789+00:00");

        source.put("table", "orders");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);
        final Struct transformedSource = transformedValue.getStruct(Envelope.FieldName.SOURCE);

        assertThat(transformedAfter.get("order_date_micros")).isEqualTo(1529487796945104L);
        assertThat(transformedAfter.get("order_date_nanos")).isEqualTo(1531461225340000104L);
        assertThat(transformedAfter.get("order_date_timestamp")).isEqualTo(1514889010123L);
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2018-01-02T16:45:30.123456789+05:30");
        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("16:45:30.123456789+05:30");

        assertThat(transformedSource.get("table")).isEqualTo("orders");
        assertThat(transformedSource.get("ts_ms")).isEqualTo(123456789L);
    }

    @Test
    public void testSingleDebeziumTimestamp() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Pacific/Easter");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Srikanth");
        before.put("order_date_zoned_timestamp", "2011-01-11T16:40:30.123456789+00:00");
        before.put("shipping_date_zoned_timestamp", "2011-02-02T11:04:30.123456789+00:00");

        source.put("table", "orders");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2011-01-11T11:40:30.123456789-05:00");
        assertThat(transformedAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2011-02-02T06:04:30.123456789-05:00");
    }

    @Test
    public void testKafkaConnectTimestamp() {
        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Africa/Cairo");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Pierre Wright");
        before.put("order_date_kc_timestamp", Date.from(LocalDateTime.of(2018, 3, 27, 2, 0, 0).toInstant(ZoneOffset.UTC)));

        source.put("table", "orders");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_kc_timestamp")).isInstanceOf(Date.class);
        assertThat(transformedAfter.get("order_date_kc_timestamp")).isEqualTo(Date.from(LocalDateTime.of(2018, 3, 27, 0, 0, 0).toInstant(ZoneOffset.UTC)));
    }

    @Test
    public void testIncludeListWithTablePrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Atlantic/Azores");
        props.put("include.list", "source:customers:after.order_date_zoned_timestamp");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_timestamp", "2020-01-01T11:55:30+00:00");
        before.put("shipping_date_zoned_timestamp", "2020-05-01T11:55:30+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2020-01-01T10:55:30-01:00");
        assertThat(transformedAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2020-05-01T11:55:30+00:00");
    }

    @Test
    public void testIncludeListWithTopicPrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "topic:db.server1.table1:order_date_zoned_time");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:55:30+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("17:25:30+05:30");
    }

    @Test
    public void testIncludeListWithNoPrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Asia/Kolkata");
        props.put("include.list", "db.server1.table1:order_date_zoned_time");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:55:30+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("17:25:30+05:30");
    }

    @Test
    public void testExcludeListWithTablePrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("exclude.list", "source:customers:order_date_zoned_timestamp");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:55:30+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("17:25:30+05:30");
    }

    @Test
    public void testExcludeListWithTopicPrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "America/Chicago");
        props.put("exclude.list", "topic:db.server1.table1:order_date_zoned_time");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:55:30+00:00");
        before.put("order_date", io.debezium.time.Date.toEpochDay(LocalDate.parse("2016-11-04"), null));

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("11:55:30+00:00");
        assertThat(transformedAfter.get("order_date")).isEqualTo(io.debezium.time.Date.toEpochDay(LocalDate.parse("2016-11-04"), null));
    }

    @Test
    public void testExcludeListWithNoPrefix() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+08:00:00");
        props.put("exclude.list", "db.server1.table1:ship_date");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:55:30+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("19:55:30+08:00");
    }

    @Test
    public void testIncludeListMultipleTables() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+03:00");
        props.put("include.list", "source:customers1,orders1,public1");
        converter.configure(props);

        final Struct customersBefore = new Struct(recordSchema);
        final Struct customersSource = new Struct(sourceSchema);

        customersBefore.put("id", (byte) 1);
        customersBefore.put("name", "John Doe");
        customersBefore.put("order_date_zoned_timestamp", "2020-01-01T11:55:30+00:00");
        customersBefore.put("shipping_date_zoned_timestamp", "2020-01-01T15:40:10+00:00");

        customersSource.put("table", "customers1");
        customersSource.put("lsn", 1);
        customersSource.put("ts_ms", 123456789L);

        final Envelope customersEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct customersPayload = customersEnvelope.create(customersBefore, customersSource, Instant.now());
        SourceRecord customersRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.customers",
                customersEnvelope.schema(),
                customersPayload);

        VerifyRecord.isValid(customersRecord);
        final SourceRecord transformedCustomersRecord = converter.apply(customersRecord);
        VerifyRecord.isValid(transformedCustomersRecord);

        final Struct transformedCustomersValue = (Struct) transformedCustomersRecord.value();
        final Struct transformedCustomersAfter = transformedCustomersValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedCustomersAfter.get("order_date_zoned_timestamp")).isEqualTo("2020-01-01T14:55:30+03:00");
        assertThat(transformedCustomersAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2020-01-01T18:40:10+03:00");

        final Struct ordersBefore = new Struct(recordSchema);
        final Struct ordersSource = new Struct(sourceSchema);

        ordersBefore.put("id", (byte) 1);
        ordersBefore.put("name", "John Doe");
        ordersBefore.put("order_date_zoned_timestamp", "2023-08-01T11:50:45+00:00");
        ordersBefore.put("shipping_date_zoned_timestamp", "2023-09-01T11:55:30+00:00");

        ordersSource.put("table", "orders1");
        ordersSource.put("lsn", 1);
        ordersSource.put("ts_ms", 123456789L);

        final Envelope ordersEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct ordersPayload = ordersEnvelope.create(ordersBefore, ordersSource, Instant.now());
        SourceRecord ordersRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.orders",
                ordersEnvelope.schema(),
                ordersPayload);

        VerifyRecord.isValid(ordersRecord);
        final SourceRecord transformedOrdersRecord = converter.apply(ordersRecord);
        VerifyRecord.isValid(transformedOrdersRecord);

        final Struct transformedOrdersValue = (Struct) transformedOrdersRecord.value();
        final Struct transformedOrdersAfter = transformedOrdersValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedOrdersAfter.get("order_date_zoned_timestamp")).isEqualTo("2023-08-01T14:50:45+03:00");
        assertThat(transformedOrdersAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2023-09-01T14:55:30+03:00");

        final Struct otherBefore = new Struct(recordSchema);
        final Struct otherSource = new Struct(sourceSchema);

        otherBefore.put("id", (byte) 1);
        otherBefore.put("name", "John Doe");
        otherBefore.put("order_date_zoned_timestamp", "2023-08-01T11:50:45+00:00");
        otherBefore.put("shipping_date_zoned_timestamp", "2023-09-01T11:55:30+00:00");

        otherSource.put("table", "other1");
        otherSource.put("lsn", 1);
        otherSource.put("ts_ms", 123456789L);

        final Envelope otherEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct otherPayload = otherEnvelope.create(otherBefore, otherSource, Instant.now());
        SourceRecord otherRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.other",
                otherEnvelope.schema(),
                otherPayload);

        VerifyRecord.isValid(otherRecord);
        final SourceRecord transformedOtherRecord = converter.apply(otherRecord);
        VerifyRecord.isValid(transformedOtherRecord);

        final Struct transformedOtherValue = (Struct) transformedOtherRecord.value();
        final Struct transformedOtherAfter = transformedOtherValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedOtherAfter.get("order_date_zoned_timestamp")).isEqualTo("2023-08-01T11:50:45+00:00"); // Should not be transformed as it does not match include list
        assertThat(transformedOtherAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2023-09-01T11:55:30+00:00"); // Should not be transformed as it does not match include list
    }

    @Test
    public void testExcludeListMultipleTables() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "-06:00");
        props.put("exclude.list", "topic:db.server1.customers,db.server1.public");
        converter.configure(props);

        final Struct customersBefore = new Struct(recordSchema);
        final Struct customersSource = new Struct(sourceSchema);

        customersBefore.put("id", (byte) 1);
        customersBefore.put("name", "John Doe");
        customersBefore.put("order_date_zoned_timestamp", "2020-01-01T11:55:30+00:00");
        customersBefore.put("shipping_date_zoned_timestamp", "2020-01-01T15:40:10+00:00");

        customersSource.put("table", "customers1");
        customersSource.put("lsn", 1);
        customersSource.put("ts_ms", 123456789L);

        final Envelope customersEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct customersPayload = customersEnvelope.create(customersBefore, customersSource, Instant.now());
        SourceRecord customersRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.customers",
                customersEnvelope.schema(),
                customersPayload);

        VerifyRecord.isValid(customersRecord);
        final SourceRecord transformedCustomersRecord = converter.apply(customersRecord);
        VerifyRecord.isValid(transformedCustomersRecord);

        final Struct transformedCustomersValue = (Struct) transformedCustomersRecord.value();
        final Struct transformedCustomersAfter = transformedCustomersValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedCustomersAfter.get("order_date_zoned_timestamp")).isEqualTo("2020-01-01T11:55:30+00:00");
        assertThat(transformedCustomersAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2020-01-01T15:40:10+00:00");

        final Struct ordersBefore = new Struct(recordSchema);
        final Struct ordersSource = new Struct(sourceSchema);

        ordersBefore.put("id", (byte) 1);
        ordersBefore.put("name", "John Doe");
        ordersBefore.put("order_date_zoned_timestamp", "2023-08-01T11:50:45+00:00");
        ordersBefore.put("shipping_date_zoned_timestamp", "2023-09-01T11:55:30+00:00");

        ordersSource.put("table", "orders1");
        ordersSource.put("lsn", 1);
        ordersSource.put("ts_ms", 123456789L);

        final Envelope ordersEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct ordersPayload = ordersEnvelope.create(ordersBefore, ordersSource, Instant.now());
        SourceRecord ordersRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.orders",
                ordersEnvelope.schema(),
                ordersPayload);

        VerifyRecord.isValid(ordersRecord);
        final SourceRecord transformedOrdersRecord = converter.apply(ordersRecord);
        VerifyRecord.isValid(transformedOrdersRecord);

        final Struct transformedOrdersValue = (Struct) transformedOrdersRecord.value();
        final Struct transformedOrdersAfter = transformedOrdersValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedOrdersAfter.get("order_date_zoned_timestamp")).isEqualTo("2023-08-01T05:50:45-06:00");
        assertThat(transformedOrdersAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2023-09-01T05:55:30-06:00");
    }

    @Test
    public void testBothIncludeExcludeList() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "topic:db.server1.customers,db.server1.public");
        props.put("exclude.list", "topic:db.server1.customers,db.server1.public");

        assertThat(catchThrowable(() -> converter.configure(props))).isInstanceOf(DebeziumException.class);
        assertThat(catchThrowable(() -> converter.configure(props))).hasMessageContaining("Both include and exclude lists are specified. Please specify only one.");
    }

    @Test
    public void testWithNoConfig() {
        final Map<String, String> props = new HashMap<>();
        props.put("include.list", "topic:db.server1.customers");

        assertThat(catchThrowable(() -> converter.configure(props))).isInstanceOf(ConfigException.class);
        assertThat(catchThrowable(() -> converter.configure(props)))
                .hasMessageContaining("Invalid value null for configuration converted.timezone: The 'converted.timezone' value is invalid: A value is required");
    }

    @Test
    public void testWithInvalidConfig() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Asia");
        props.put("include.list", "topic:db.server1.customers");

        assertThat(catchThrowable(() -> converter.configure(props))).isInstanceOf(DebeziumException.class);
        assertThat(catchThrowable(() -> converter.configure(props)))
                .hasMessageContaining(
                        "Invalid timezone format. Please specify either a geographic timezone (e.g. America/Los_Angeles) or a UTC offset in the format of +/-hh:mm, (e.g. +08:00).");
    }

    @Test
    public void testExcludeListWithMultipleFields() {
        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Europe/Moscow");
        props.put("exclude.list", "topic:db.server1.customers:order_date_zoned_time,db.server1.inventory:order_date");
        converter.configure(props);

        final Struct customersBefore = new Struct(recordSchema);
        customersBefore.put("id", (byte) 1);
        customersBefore.put("name", "Amy Rose");
        customersBefore.put("order_date_zoned_time", "10:19:25+00:00");

        final Struct customersSource = new Struct(sourceSchema);
        customersSource.put("table", "customers");
        customersSource.put("lsn", 1);
        customersSource.put("ts_ms", 123456789L);

        final Envelope customersEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct customersPayload = customersEnvelope.create(customersBefore, customersSource, Instant.now());
        SourceRecord customersRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.customers",
                customersEnvelope.schema(),
                customersPayload);

        VerifyRecord.isValid(customersRecord);
        final SourceRecord transformedCustomersRecord = converter.apply(customersRecord);
        VerifyRecord.isValid(transformedCustomersRecord);

        final Struct transformedCustomersValue = (Struct) transformedCustomersRecord.value();
        final Struct transformedCustomersAfter = transformedCustomersValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedCustomersAfter.get("name")).isEqualTo("Amy Rose");
        assertThat(transformedCustomersAfter.get("order_date_zoned_time")).isEqualTo("10:19:25+00:00");

        final Struct inventoryBefore = new Struct(recordSchema);
        inventoryBefore.put("id", (byte) 1);
        inventoryBefore.put("name", "Amy Rose");
        inventoryBefore.put("order_date_zoned_time", "19:19:25+00:00");

        final Struct inventorySource = new Struct(sourceSchema);
        inventorySource.put("table", "inventory");
        inventorySource.put("lsn", 1);
        inventorySource.put("ts_ms", 123456789L);

        final Envelope inventoryEnvelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct inventoryPayload = inventoryEnvelope.create(inventoryBefore, inventorySource, Instant.now());
        SourceRecord inventoryRecord = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.inventory",
                inventoryEnvelope.schema(),
                inventoryPayload);

        VerifyRecord.isValid(inventoryRecord);
        final SourceRecord transformedInventoryRecord = converter.apply(inventoryRecord);
        VerifyRecord.isValid(transformedInventoryRecord);

        final Struct transformedInventoryValue = (Struct) transformedInventoryRecord.value();
        final Struct transformedInventoryAfter = transformedInventoryValue.getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedInventoryAfter.get("name")).isEqualTo("Amy Rose");
        assertThat(transformedInventoryAfter.get("order_date_zoned_time")).isEqualTo("22:19:25+03:00");
    }

    @Test
    public void testDayLightSavings() {
        String withDayLightSavingsInstant = "2014-06-22T10:15:30Z"; // DST is in effect
        String withoutDayLightSavingsInstant = "2014-12-22T10:15:30Z"; // DST is not in effect
        Clock clockWithDayLightSavings = Clock.fixed(Instant.parse(withDayLightSavingsInstant), ZoneId.of("UTC"));
        Clock clockWithoutDayLightSavings = Clock.fixed(Instant.parse(withoutDayLightSavingsInstant), ZoneId.of("UTC"));

        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Europe/Paris");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Amy Rose");
        before.put("order_date_zoned_timestamp", Instant.now(clockWithDayLightSavings).toString());
        before.put("shipping_date_zoned_timestamp", Instant.now(clockWithoutDayLightSavings).toString());

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2014-06-22T12:15:30+02:00");
        assertThat(transformedAfter.get("shipping_date_zoned_timestamp")).isEqualTo("2014-12-22T11:15:30+01:00");
    }

    @Test
    @FixFor("debezium/dbz#3420")
    public void testZonedTimestampNearDayLightSavingsChange() {
        assertZonedTimestampConversion("Europe/Berlin", "2026-03-29T01:30:00Z", "2026-03-29T03:30:00+02:00");
        assertZonedTimestampConversion("Europe/Berlin", "2026-10-25T01:30:00Z", "2026-10-25T02:30:00+01:00");
        assertZonedTimestampConversion("America/New_York", "2026-03-08T05:00:00Z", "2026-03-08T00:00:00-05:00");
        assertZonedTimestampConversion("America/New_York", "2026-11-01T03:00:00Z", "2026-10-31T23:00:00-04:00");
    }

    private void assertZonedTimestampConversion(String timezone, String value, String expected) {
        final TimezoneConverter<SourceRecord> converter = new TimezoneConverter<>();
        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", timezone);
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Amy Rose");
        before.put("order_date_zoned_timestamp", value);

        source.put("table", "customers");
        source.put("lsn", 1);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                envelope.create(before, source, Instant.now()));

        final Struct transformedAfter = ((Struct) converter.apply(record).value()).getStruct(Envelope.FieldName.AFTER);
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo(expected);
    }

    @Test
    public void testUnsupportedLogicalTypes() {
        final LogInterceptor logInterceptor = new LogInterceptor(TimezoneConverter.class);

        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Europe/Moscow");
        props.put("include.list", "source:customers:order_date");
        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Amy Rose");
        before.put("order_date", io.debezium.time.Date.toEpochDay(LocalDate.parse("2016-11-04"), null));
        before.put("ship_date", io.debezium.time.Date.toEpochDay(LocalDate.parse("2016-11-06"), null));

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        converter.apply(record);
        assertThat(logInterceptor.containsMessage("Skipping conversion for unsupported logical type: io.debezium.time.Date for field: order_date")).isTrue();
    }

    @Test
    public void testSourceBlockTimestamp() {
        Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "Europe/Moscow");
        props.put("include.list", "source:customers:source.ts_ms");

        converter.configure(props);

        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "Amy Rose");
        before.put("order_date_zoned_time", "11:15:30.123456789+00:00");

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 1234567890L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedSource = transformedValue.getStruct(Envelope.FieldName.SOURCE);
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedSource.get("ts_ms")).isEqualTo(1245367890L);
        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("11:15:30.123456789+00:00");
    }

    @Test
    public void testEpochTimezoneConversion() {
        Map<String, String> props = new HashMap<>();
        props.put("include.list", "source:customers:source.ts_ms,customers:source.ts_ns,customers:source.ts_us,customers:source.random,customers:order_date_zoned_time");
        props.put("converted.timezone", "Asia/Kolkata");
        converter.configure(props);

        Struct source = new Struct(sourceSchema);

        source.put("ts_ms", 1762652621071L);
        source.put("ts_ns", 1762652621071088000L);
        source.put("ts_us", 1762652621071088L);
        source.put("random", 125L);
        source.put("lsn", 1);
        source.put("table", "customers");

        final Struct before = new Struct(recordSchema);

        before.put("id", (byte) 1);
        before.put("name", "Amy Rose");
        before.put("order_date_zoned_time", "11:00:00.123456789+00:00");

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();
        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        Struct transformedValue = (Struct) transformedRecord.value();
        Struct transformedSource = transformedValue.getStruct("source");
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("16:30:00.123456789+05:30");
        assertThat(transformedSource.getInt64("ts_ms")).isEqualTo(1762672421071L);
        assertThat(transformedSource.getInt64("ts_ns")).isEqualTo(1762672421071088000L);
        assertThat(transformedSource.getInt64("ts_us")).isEqualTo(1762672421071088L);
        assertThat(transformedSource.getInt64("random")).isEqualTo(125L);
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testIncludeListWithHyphenatedTopicName() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "topic:orders-topic-1:order_date_zoned_time");
        converter.configure(props);

        final Struct transformedAfter = applyToHyphenatedRecord("orders-topic-1", "customers");

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("16:45:30.123456789+05:30");
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2018-01-02T11:15:30.123456789+00:00");
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testIncludeListWithHyphenatedTableNames() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "source:other-orders-table:order_date_zoned_time,my-orders-table:order_date_zoned_timestamp");
        converter.configure(props);

        final Struct transformedAfter = applyToHyphenatedRecord("db.server1.table1", "my-orders-table");

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("11:15:30.123456789+00:00");
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2018-01-02T16:45:30.123456789+05:30");
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testExcludeListWithHyphenatedTopicName() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("exclude.list", "topic:orders-topic-1:order_date_zoned_time");
        converter.configure(props);

        final Struct transformedAfter = applyToHyphenatedRecord("orders-topic-1", "customers");

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("11:15:30.123456789+00:00");
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2018-01-02T16:45:30.123456789+05:30");
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testIncludeListWithHyphenatedMatchName() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "my-orders-table:order_date_zoned_timestamp");
        converter.configure(props);

        final Struct transformedAfter = applyToHyphenatedRecord("db.server1.topic1", "my-orders-table");

        assertThat(transformedAfter.get("order_date_zoned_time")).isEqualTo("11:15:30.123456789+00:00");
        assertThat(transformedAfter.get("order_date_zoned_timestamp")).isEqualTo("2018-01-02T16:45:30.123456789+05:30");
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testIncludeListWithInvalidFormat() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("include.list", "topic:orders:created_at:extra");

        assertThat(catchThrowable(() -> converter.configure(props))).isInstanceOf(DebeziumException.class);
        assertThat(catchThrowable(() -> converter.configure(props))).hasMessageContaining("Invalid include list format.");
    }

    @Test
    @FixFor("debezium/dbz#2667")
    public void testExcludeListWithInvalidFormat() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        props.put("exclude.list", "topic::created_at");

        assertThat(catchThrowable(() -> converter.configure(props))).isInstanceOf(DebeziumException.class);
        assertThat(catchThrowable(() -> converter.configure(props))).hasMessageContaining("Invalid exclude list format.");
    }

    private Struct applyToHyphenatedRecord(String topic, String table) {
        final Struct before = new Struct(recordSchema);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_zoned_time", "11:15:30.123456789+00:00");
        before.put("order_date_zoned_timestamp", "2018-01-02T11:15:30.123456789+00:00");

        source.put("table", table);
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchema)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        final SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                topic,
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        return ((Struct) transformedRecord.value()).getStruct(Envelope.FieldName.AFTER);
    }

    @Test
    @FixFor("debezium/dbz#2723")
    public void testExplicitNullIsNotReplacedWithSchemaDefaultValue() {
        final Map<String, String> props = new HashMap<>();
        props.put("converted.timezone", "+05:30");
        converter.configure(props);

        final Schema recordSchemaWithDefaults = SchemaBuilder.struct().optional()
                .field("id", Schema.INT8_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("order_date_timestamp", Timestamp.builder().optional().defaultValue(1514908810123L).build())
                .field("order_date_zoned_timestamp", ZonedTimestamp.builder().optional().defaultValue("2023-08-01T11:50:45+00:00").build())
                .build();

        final Struct before = new Struct(recordSchemaWithDefaults);
        final Struct source = new Struct(sourceSchema);

        before.put("id", (byte) 1);
        before.put("name", "John Doe");
        before.put("order_date_timestamp", null);
        before.put("order_date_zoned_timestamp", null);

        source.put("table", "customers");
        source.put("lsn", 1);
        source.put("ts_ms", 123456789L);

        final Envelope envelope = Envelope.defineSchema()
                .withName("dummy.Envelope")
                .withRecord(recordSchemaWithDefaults)
                .withSource(sourceSchema)
                .build();

        final Struct payload = envelope.create(before, source, Instant.now());

        SourceRecord record = new SourceRecord(
                new HashMap<>(),
                new HashMap<>(),
                "db.server1.table1",
                envelope.schema(),
                payload);

        VerifyRecord.isValid(record);
        final SourceRecord transformedRecord = converter.apply(record);
        VerifyRecord.isValid(transformedRecord);

        final Struct transformedValue = (Struct) transformedRecord.value();
        final Struct transformedAfter = transformedValue.getStruct(Envelope.FieldName.AFTER);

        assertThat(transformedAfter.getWithoutDefault("order_date_timestamp")).isNull();
        assertThat(transformedAfter.getWithoutDefault("order_date_zoned_timestamp")).isNull();
        assertThat(transformedAfter.schema().field("order_date_timestamp").schema().defaultValue()).isEqualTo(1514908810123L);
        assertThat(transformedAfter.schema().field("order_date_zoned_timestamp").schema().defaultValue()).isEqualTo("2023-08-01T11:50:45+00:00");
    }
}
