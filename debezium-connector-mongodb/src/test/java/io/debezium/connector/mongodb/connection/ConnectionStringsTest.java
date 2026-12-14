/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.mongodb.ConnectionString;

/**
 * Tests that {@link ConnectionStrings#mask(String)} removes credentials from raw plaintext connection strings,
 * independently of how the MongoDB driver renders {@code ConnectionString.toString()}.
 */
public class ConnectionStringsTest {

    @Test
    void shouldAppendParameterAndPreserveCredentialsAndOptions() {
        // Driver 5.15+ redacts ConnectionString.toString(), so appendParameter must use the raw
        // connection string to keep credentials and option values in the reconstructed instance.
        final var input = new ConnectionString("mongodb://appuser:secret123@localhost:27017/?replicaSet=rs0");

        final var result = ConnectionStrings.appendParameter(input, "readPreference", "secondaryPreferred");

        assertThat(result.getRequiredReplicaSetName()).isEqualTo("rs0");
        assertThat(result.getReadPreference().getName()).isEqualTo("secondaryPreferred");
        assertThat(result.getCredential()).isNotNull();
        assertThat(result.getCredential().getUserName()).isEqualTo("appuser");
        assertThat(result.getCredential().getPassword()).isEqualTo("secret123".toCharArray());
    }

    @Test
    void shouldMaskPlaintextUserNameAndPassword() {
        final var input = "mongodb://admin:password@localhost:27017/";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).doesNotContain("admin");
        assertThat(masked).doesNotContain("password");
        assertThat(masked).contains("localhost:27017");
        assertThat(masked).contains("***");
    }

    @Test
    void shouldMaskPlaintextAuthSource() {
        final var input = "mongodb://appuser:secret123@localhost:27017/?authSource=admin";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).doesNotContain("appuser");
        assertThat(masked).doesNotContain("secret123");
        assertThat(masked).doesNotContain("admin");
        assertThat(masked).contains("localhost:27017");
    }

    @Test
    void shouldMaskPlaintextPercentEncodedPassword() {
        final var input = "mongodb://debezium:p%40ss%3Aw0rd@localhost:27017/?replicaSet=rs0";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).doesNotContain("debezium");
        assertThat(masked).doesNotContain("p%40ss%3Aw0rd");
        assertThat(masked).doesNotContain("p@ss:w0rd");
        assertThat(masked).contains("rs0");
    }

    @Test
    void shouldMaskPlaintextPercentEncodedUserNameAndPassword() {
        final var input = "mongodb://deb%40user:s%2Fecret@localhost:27017/?replicaSet=rs0";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).doesNotContain("deb%40user");
        assertThat(masked).doesNotContain("deb@user");
        assertThat(masked).doesNotContain("s%2Fecret");
        assertThat(masked).doesNotContain("s/ecret");
        assertThat(masked).contains("rs0");
    }

    @Test
    void shouldMaskPlaintextX509UserName() {
        final var input = "mongodb://CN%3Dclient%2COU%3Ddebezium@localhost:27017/?authMechanism=MONGODB-X509";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).doesNotContain("CN%3Dclient%2COU%3Ddebezium");
        assertThat(masked).doesNotContain("CN=client,OU=debezium");
        assertThat(masked).doesNotContain("debezium");
        assertThat(masked).contains("localhost:27017");
    }

    @Test
    void shouldReturnConnectionStringWithoutCredentialsUnchanged() {
        final var input = "mongodb://localhost:27017/";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).isEqualTo(input);
    }

    @Test
    void shouldNotThrowAndMaskUserInfoWhenInputCannotBeParsed() {
        final var input = "mongodb://<hidden>@localhost:27017/?authmechanism=<hidden>";

        final var masked = ConnectionStrings.mask(input);

        assertThat(masked).contains("***@localhost:27017");
        assertThat(masked).doesNotContain("<hidden>@");
    }
}
