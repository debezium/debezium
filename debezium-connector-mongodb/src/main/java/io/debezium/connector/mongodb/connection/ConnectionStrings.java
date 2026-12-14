/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.connection;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.mongodb.ConnectionString;
import com.mongodb.MongoCredential;

import io.debezium.util.Strings;

/**
 * Host string parsing utilities
 */
public final class ConnectionStrings {

    public static final String CLUSTER_RS_NAME = "cluster";

    private ConnectionStrings() {
        // intentionally private;
    }

    /**
     * Regular expression that extracts the hosts for the replica sets. The raw expression is
     * {@code (([^/]+)\/))?(.+)}.
     */
    private static final Pattern HOST_PATTERN = Pattern.compile("(([^/]+)\\/)?(.+)");

    public static Optional<String> parseFromHosts(String hosts) {
        return matcher(hosts).map(m -> connectionString(m.group(2), m.group(3)));
    }

    public static ConnectionString appendParameter(ConnectionString connectionString, String name, String value) {
        // Use getConnectionString() rather than toString(), which redacts credentials and query option
        // values since driver 5.15; toString() would make the reconstructed ConnectionString lose that data.
        return new ConnectionString(appendParameter(connectionString.getConnectionString(), name, value));
    }

    /**
     * Appends new parameter to connection string
     *
     * @param connectionString original connection string
     * @param name parameter name
     * @param value parameter value
     * @return new connection string with added parameter
     */
    public static String appendParameter(String connectionString, String name, String value) {
        var param = name + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8);

        if (connectionString.endsWith("?")) {
            return connectionString + param;
        }
        if (connectionString.endsWith("/")) {
            return connectionString + "?" + param;
        }

        var pos = connectionString.lastIndexOf("?");
        if (pos == -1) {
            return connectionString + "/?" + param;
        }

        return connectionString + "&" + param;
    }

    public static String appendParameters(String connectionString, String parameters) {
        if (parameters == null || parameters.isBlank()) {
            return connectionString;
        }
        if (connectionString.endsWith("?")) {
            return connectionString + parameters;
        }
        if (connectionString.endsWith("/")) {
            return connectionString + "?" + parameters;
        }

        var pos = connectionString.lastIndexOf("?");
        if (pos == -1) {
            return connectionString + "/?" + parameters;
        }

        return connectionString + "&" + parameters;
    }

    /**
     * Mask credential information in connection string
     *
     * @param connectionString original connection string
     * @return connection string with masked credential information
     */
    public static String mask(String connectionString) {
        final MongoCredential credentials;
        try {
            credentials = new ConnectionString(connectionString).getCredential();
        }
        catch (IllegalArgumentException e) {
            // The connection string can already be in a redacted form (for example from
            // ConnectionString.toString()) that the driver cannot parse again. Mask only the
            // user information so that no credentials can leak.
            return maskUserInfo(connectionString);
        }

        return credentials == null ? connectionString
                : Strings.mask(
                        maskUserInfo(connectionString),
                        "***",
                        credentials.getUserName(),
                        credentials.getSource(),
                        credentials.getPassword() != null ? String.valueOf(credentials.getPassword()) : null);
    }

    /**
     * Mask the user information section of the connection string as it is written. The credentials
     * provided by {@link ConnectionString#getCredential()} are decoded, so they cannot be found in
     * the connection string when they contain percent-encoded characters.
     *
     * @param connectionString original connection string
     * @return connection string with masked user information
     */
    private static String maskUserInfo(String connectionString) {
        var schemeEnd = connectionString.indexOf("://");
        if (schemeEnd == -1) {
            return connectionString;
        }
        var userInfoStart = schemeEnd + 3;
        var hostsEnd = connectionString.indexOf('/', userInfoStart);
        var authority = hostsEnd == -1 ? connectionString.substring(userInfoStart) : connectionString.substring(userInfoStart, hostsEnd);
        var userInfoEnd = authority.lastIndexOf('@');
        if (userInfoEnd == -1) {
            return connectionString;
        }
        var maskedUserInfo = authority.substring(0, userInfoEnd).contains(":") ? "***:***" : "***";
        return connectionString.substring(0, userInfoStart) + maskedUserInfo + connectionString.substring(userInfoStart + userInfoEnd);
    }

    public static String mask(ConnectionString connectionString) {
        return mask(connectionString.toString());
    }

    private static String connectionString(String rsName, String host) {
        if (rsName == null) {
            return String.format("mongodb://%s/", host);
        }
        else {
            return String.format("mongodb://%s/?replicaSet=%s", host, rsName);
        }
    }

    private static Optional<Matcher> matcher(String hosts) {
        if (hosts == null || hosts.isBlank()) {
            return Optional.empty();
        }
        Matcher matcher = HOST_PATTERN.matcher(hosts);
        if (!matcher.matches()) {
            return Optional.empty();
        }
        return Optional.of(matcher);
    }
}
