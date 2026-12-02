/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.infinispan.protostream.ProtobufUtil;
import org.infinispan.protostream.SerializationContext;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.ehcache.serialization.LogMinerEventSerializer;
import io.debezium.connector.oracle.logminer.buffered.infinispan.marshalling.LogMinerEventMarshallerImpl;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * Verifies that the Ehcache serializer and the Infinispan marshaller write and read back every
 * field of a {@link LogMinerRedoEvent}, the only event type stored in the transaction buffer.
 *
 * @author Chris Cranford
 */
public class LogMinerRedoEventSerializationTest {

    private static final TableId TABLE = TableId.parse("db.schema.table");
    private static final Instant CHANGE_TIME = Instant.now();

    // Redo SQL over 64KB, beyond what DataOutput.writeUTF can store
    private static final String LARGE_REDO_SQL = "insert into \"SCHEMA\".\"TABLE\"(\"DATA\") values ('" + "x".repeat(70_000) + "');";

    static LogMinerRedoEvent[] events() {
        return new LogMinerRedoEvent[]{
                new LogMinerRedoEvent(EventType.INSERT, Scn.valueOf(100), TABLE, "AAAPmLAAMAAAAMdAAA", "1", CHANGE_TIME,
                        "TABLE", "USERS", LARGE_REDO_SQL, 0, "info", 5L, 1234L, 5678L, 1055, false),
                new LogMinerRedoEvent(EventType.XML_BEGIN, Scn.valueOf(101), TABLE, "AAAAAAAAAAAAAAAAAB", "2", CHANGE_TIME,
                        null, null, null, 2, null, 6L, 0L, 0L, 1, false),
                new LogMinerRedoEvent(EventType.UPDATE, Scn.valueOf(102), TableId.parse("db.schema.other"), "AAAAAAAAAAAAAAAAAC", "3", CHANGE_TIME,
                        "OTHER", "USERS", "update \"SCHEMA\".\"OTHER\" set \"DATA\" = 'x';", 0, null, 7L, 0L, 0L, 1, true)
        };
    }

    @ParameterizedTest
    @MethodSource("events")
    @FixFor("debezium/dbz#2943")
    public void shouldRoundTripRedoEventWithEhcacheSerializer(LogMinerRedoEvent event) throws Exception {
        final LogMinerEventSerializer serializer = new LogMinerEventSerializer(getClass().getClassLoader());

        final LogMinerEvent read = serializer.read(serializer.serialize(event));

        assertThat(read).isInstanceOf(LogMinerRedoEvent.class);
        assertThat(read).isEqualTo(event);
    }

    @ParameterizedTest
    @MethodSource("events")
    @FixFor("debezium/dbz#2943")
    public void shouldRoundTripRedoEventWithInfinispanMarshaller(LogMinerRedoEvent event) throws Exception {
        final SerializationContext context = ProtobufUtil.newSerializationContext();
        final LogMinerEventMarshallerImpl initializer = new LogMinerEventMarshallerImpl();
        initializer.registerSchema(context);
        initializer.registerMarshallers(context);

        final Object read = ProtobufUtil.fromWrappedByteArray(context, ProtobufUtil.toWrappedByteArray(context, event));

        assertThat(read).isInstanceOf(LogMinerRedoEvent.class);
        assertThat(read).isEqualTo(event);
    }
}
