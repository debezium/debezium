/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import org.bson.UuidRepresentation;
import org.junit.jupiter.api.Test;

import com.mongodb.ConnectionString;

import io.debezium.connector.mongodb.connection.ConnectionStrings;
import io.debezium.doc.FixFor;

public class ConnectionStringsTest {

    @Test
    @FixFor("debezium/dbz#3304")
    void shouldAppendParameterToConnectionStringPreservingCredentialsAndOptions() {
        // Driver 5.15+ redacts ConnectionString.toString() (replacing credentials and option values
        // with "<hidden>"), so this test makes sure appendParameter does not use toString().
        final var uri = new ConnectionString("mongodb://appuser:secret123@localhost:27017/?replicaSet=rs0&uuidRepresentation=standard");

        final var result = ConnectionStrings.appendParameter(uri, "appName", "debezium");

        assertThat(result.getApplicationName()).isEqualTo("debezium");
        assertThat(result.getRequiredReplicaSetName()).isEqualTo("rs0");
        assertThat(result.getUuidRepresentation()).isEqualTo(UuidRepresentation.STANDARD);
        assertThat(result.getCredential()).isNotNull();
        assertThat(result.getCredential().getUserName()).isEqualTo("appuser");
        assertThat(result.getCredential().getPassword()).isEqualTo("secret123".toCharArray());
    }

    @Test
    @FixFor("debezium/dbz#3304")
    void shouldMaskConnectionStringWithValidatedOptions() {
        final var uri = new ConnectionString("mongodb://appuser:secret123@localhost:27017/?replicaSet=rs0&uuidRepresentation=standard");

        assertThat(ConnectionStrings.mask(uri))
                .isEqualTo("mongodb://***:***@localhost:27017/?replicaSet=rs0&uuidRepresentation=standard");
    }
}
