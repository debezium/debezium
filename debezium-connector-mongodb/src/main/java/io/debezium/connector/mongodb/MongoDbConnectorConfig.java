/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static java.util.function.Predicate.not;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Struct;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.mongodb.ConnectionString;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.ConnectorConfigValidationHelper;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.config.Field.ValidationOutput;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.mongodb.connection.DefaultMongoDbAuthProvider;
import io.debezium.connector.mongodb.connection.MongoDbAuthProvider;
import io.debezium.connector.mongodb.shared.SharedMongoDbConnectorConfig;
import io.debezium.schema.DefaultTopicNamingStrategy;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Strings;

/**
 * The configuration properties.
 */
public class MongoDbConnectorConfig extends CommonConnectorConfig implements SharedMongoDbConnectorConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(MongoDbConnectorConfig.class);

    protected static final Pattern PATTERN_SPILT = Pattern.compile(",");

    protected static final Pattern FIELD_EXCLUDE_LIST_PATTERN = Pattern
            .compile("^[*|\\w|\\-|\\s*]+(?:\\.[*|\\w|\\-]+\\.[*|\\w|\\-]+)+(\\.[*|\\w|\\-]+)*\\s*$");
    protected static final String QUALIFIED_FIELD_EXCLUDE_LIST_PATTERN = "<databaseName>.<collectionName>.<fieldName>.<nestedFieldName>";
    protected static final Pattern FIELD_RENAMES_PATTERN = Pattern
            .compile("^[*|\\w|\\-|\\s*]+(?:\\.[*|\\w|\\-]+\\.[*|\\w|\\-]+)+(\\.[*|\\w|\\-]+)*:(?:[*|\\w|\\-]+)+\\s*$");
    protected static final String QUALIFIED_FIELD_RENAMES_PATTERN = "<databaseName>.<collectionName>.<fieldName>.<nestedFieldName>:<newNestedFieldName>";

    public static final String ADMIN_DATABASE_NAME = "admin";

    /**
     * The set of predefined SnapshotMode options or aliases.
     */
    public enum SnapshotMode implements EnumeratedValue {

        /**
         * Performs a snapshot of data and schema upon each connector start.
         */
        ALWAYS("always"),

        /**
         * Perform a snapshot only upon initial startup of a connector.
         */
        INITIAL("initial"),

        /**
         * Never perform a snapshot and only receive new data changes.
         */
        NO_DATA("no_data"),

        /**
         * Perform a snapshot and then stop before attempting to receive any logical changes.
         */
        INITIAL_ONLY("initial_only"),

        /**
         * Perform a snapshot when it is needed.
         */
        WHEN_NEEDED("when_needed"),

        /**
         * Allows control over snapshots by setting connectors properties prefixed with 'snapshot.mode.configuration.based'.
         */
        CONFIGURATION_BASED("configuration_based"),

        /**
         * Inject a custom snapshotter, which allows for more control over snapshots.
         */
        CUSTOM("custom");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SnapshotMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (SnapshotMode option : SnapshotMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotMode parse(String value, String defaultValue) {
            SnapshotMode mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    /**
     * The legacy combinations of pre- and post-image policies.
     *
     * @deprecated Use {@link PreImageMode} and {@link PostImageMode} instead.
     */
    @Deprecated
    public enum CaptureMode implements EnumeratedValue {

        /**
         * Change capture based on MongoDB Change Streams support.
         */
        CHANGE_STREAMS("change_streams", true, false, false),

        /**
         * Change capture based on MongoDB change Streams support.
         * The update message will contain the full document.
         */
        CHANGE_STREAMS_UPDATE_FULL("change_streams_update_full", true, true, false),

        /**
         * Change capture based on MongoDB Change Streams support with pre-image.
         * When applicable, the change event will include the full document before change.
         */
        CHANGE_STREAMS_WITH_PRE_IMAGE("change_streams_with_pre_image", true, false, true),

        /**
         * Change capture based on MongoDB change Streams support with pre-image.
         * When applicable, the change event will include the full document before change.
         * The update message will contain the full document.
         */
        CHANGE_STREAMS_UPDATE_FULL_WITH_PRE_IMAGE("change_streams_update_full_with_pre_image", true, true, true);

        private final String value;
        private final boolean changeStreams;
        private final boolean fullUpdate;
        private final boolean includePreImage;

        CaptureMode(String value, boolean changeStreams, boolean fullUpdate, boolean includePreImage) {
            this.value = value;
            this.changeStreams = changeStreams;
            this.fullUpdate = fullUpdate;
            this.includePreImage = includePreImage;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static CaptureMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (CaptureMode option : CaptureMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static CaptureMode parse(String value, String defaultValue) {
            CaptureMode mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }

        public boolean isFullUpdate() {
            return fullUpdate;
        }

        public boolean isIncludePreImage() {
            return includePreImage;
        }
    }

    /**
     * The legacy methods for retrieving updated documents.
     *
     * @deprecated Use {@link PostImageMode} instead.
     */
    @Deprecated
    public enum FullUpdateType implements EnumeratedValue {

        /**
         * Full update is performed via separate document lookup call
         */
        LOOKUP("lookup", false),

        /**
         * Full update utilises MongoDB post images
         */
        POST_IMAGE("post_image", true),

        /**
         * Full update requires a MongoDB post-image and fails if it is unavailable.
         */
        POST_IMAGE_REQUIRED("post_image_required", true);

        private final String value;
        private final boolean postImage;

        FullUpdateType(String value, boolean postImage) {
            this.value = value;
            this.postImage = postImage;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static FullUpdateType parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (FullUpdateType option : FullUpdateType.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static FullUpdateType parse(String value, String defaultValue) {
            FullUpdateType type = parse(value);

            if (type == null && defaultValue != null) {
                type = parse(defaultValue);
            }

            return type;
        }

        public boolean isPostImage() {
            return postImage;
        }
    }

    /**
     * Controls how the connector retrieves the full document after an update.
     */
    public enum PostImageMode implements EnumeratedValue {
        OFF("off"),
        LOOKUP("lookup"),
        POST_IMAGE("post_image"),
        POST_IMAGE_REQUIRED("post_image_required");

        private final String value;

        PostImageMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        public boolean isEnabled() {
            return this != OFF;
        }

        public boolean isRequired() {
            return this == POST_IMAGE_REQUIRED;
        }

        public boolean isPostImage() {
            return this == POST_IMAGE || isRequired();
        }

        public static PostImageMode parse(String value) {
            if (value != null) {
                for (var mode : values()) {
                    if (mode.value.equalsIgnoreCase(value.trim())) {
                        return mode;
                    }
                }
            }
            return null;
        }
    }

    /**
     * Controls whether a missing pre-image is allowed.
     */
    public enum PreImageMode implements EnumeratedValue {
        OFF("off"),
        WHEN_AVAILABLE("when_available"),
        REQUIRED("required");

        private final String value;

        PreImageMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        public boolean isEnabled() {
            return this != OFF;
        }

        public boolean isRequired() {
            return this == REQUIRED;
        }

        public static PreImageMode parse(String value) {
            if (value == null || value.isBlank()) {
                return OFF;
            }
            for (var mode : values()) {
                if (mode.value.equalsIgnoreCase(value.trim())) {
                    return mode;
                }
            }
            return null;
        }
    }

    /**
     * The set of predefined CaptureScope options or aliases.
     */
    public enum CaptureScope implements EnumeratedValue {
        /**
         * Capture changes from entire MongoDB deployment
         * <p>
         * The MongoDB user used by debezium needs the following permissions/roles
         * <ul>
         *     <li>read role for any database
         * </ul>
         */
        DEPLOYMENT("deployment"),

        /**
         * Capture changes from database.
         * <p>
         * The MongoDB user used by debezium needs the following permissions/roles
         * <ul>
         *     <li>read role for database specified by {@link MongoDbConnectorConfig#CAPTURE_TARGET}</li>
         *     <li>write permissions to the signalling collection</li>
         * </ul>
         *
         * Additionally, the signaling collection has to reside under {@link MongoDbConnectorConfig#CAPTURE_TARGET}
         */
        DATABASE("database"),

        /**
         * Capture changes from collection.
         * <p>
         * The MongoDB user used by debezium needs the following permissions/roles
         * <ul>
         *     <li>read role for collection specified by {@link MongoDbConnectorConfig#CAPTURE_TARGET}</li>
         * </ul>
         *
         */
        COLLECTION("collection");

        private final String value;

        CaptureScope(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static CaptureScope parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (CaptureScope option : CaptureScope.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static CaptureScope parse(String value, String defaultValue) {
            CaptureScope mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    /**
     * The set of predefined CursorPipelineOrder options or aliases.
     */
    public enum CursorPipelineOrder implements EnumeratedValue {
        /**
         * Internal stages first, then user stages
         */
        INTERNAL_FIRST("internal_first"),

        /**
         * User stages first, then internal stages
         */
        USER_FIRST("user_first"),

        /**
         * Only user stages (replacing internal stages)
         */
        USER_ONLY("user_only");

        private String value;

        CursorPipelineOrder(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static CursorPipelineOrder parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (CursorPipelineOrder option : CursorPipelineOrder.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static CursorPipelineOrder parse(String value, String defaultValue) {
            CursorPipelineOrder mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    /**
     * The set of predefined CursorPipelineOrder options or aliases.
     */
    public enum FiltersMatchMode implements EnumeratedValue {
        /**
         * Match by regex (use fully qualified name for collections)
         */
        REGEX("regex"),

        /**
         * Match by simple comparison (use simple name for collections)
         */
        LITERAL("literal");

        private String value;

        FiltersMatchMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static FiltersMatchMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (FiltersMatchMode option : FiltersMatchMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static FiltersMatchMode parse(String value, String defaultValue) {
            FiltersMatchMode mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    /**
     * The set of predefined OversizeHandlingMode options or aliases.
     */
    public enum OversizeHandlingMode implements EnumeratedValue {
        /**
         * Fail if oversized event is encoutered
         */
        FAIL("fail"),

        /**
         * Skip oversized events
         */
        SKIP("skip"),

        /**
         * Split oversized events (only supported for MongoDB 6.0.9 and later
         */
        SPLIT("split");

        private String value;

        OversizeHandlingMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static OversizeHandlingMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            for (OversizeHandlingMode option : OversizeHandlingMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }

            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static OversizeHandlingMode parse(String value, String defaultValue) {
            OversizeHandlingMode mode = parse(value);

            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }

            return mode;
        }
    }

    /**
     * The set of different ways the connector serializes MongoDB Extended JSON in event payloads.
     */
    public enum JsonSerializationMode implements EnumeratedValue {
        /**
         * Serializes full documents using MongoDB Extended JSON v1 strict mode and updated fields using MongoDB Extended JSON v2 relaxed mode.
         */
        LEGACY("legacy"),
        /**
         * Serializes using MongoDB Extended JSON v1 strict mode (deprecated legacy format).
         */
        STRICT("strict"),
        /**
         * Serializes using MongoDB Extended JSON v2 canonical mode.
         */
        EXTENDED("extended"),
        /**
         * Serializes using MongoDB Extended JSON v2 relaxed mode.
         */
        RELAXED("relaxed");

        private final String value;

        JsonSerializationMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static JsonSerializationMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (JsonSerializationMode option : JsonSerializationMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static JsonSerializationMode parse(String value, String defaultValue) {
            JsonSerializationMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    /**
     * The set of predefined modes for deriving the change event key from a document.
     */
    public enum ChangeEventKeyMode implements EnumeratedValue {
        /**
         * Uses only the {@code _id} field of the document. In a sharded cluster {@code _id} is only guaranteed to be
         * unique within a shard, so distinct documents may produce the same change event key.
         */
        ID("id"),

        /**
         * Uses the change stream {@code documentKey}, which is the shard key followed by {@code _id} for sharded
         * collections and just {@code _id} otherwise. This makes the key unique across the whole cluster.
         */
        DOCUMENT_KEY("document_key");

        private final String value;

        ChangeEventKeyMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static ChangeEventKeyMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (ChangeEventKeyMode option : ChangeEventKeyMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static ChangeEventKeyMode parse(String value, String defaultValue) {
            ChangeEventKeyMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    protected static final int DEFAULT_SNAPSHOT_FETCH_SIZE = 0;

    public static final Field ALLOW_OFFSET_INVALIDATION = Field.createInternal("mongodb.allow.offset.invalidation")
            .withDescription("Allows offset invalidation when required by change of connection mode")
            .withDefault(false)
            .withType(Type.BOOLEAN);

    public static final Field USER = Field.create("mongodb.user")
            .withDisplayName("User")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withDescription("Database user for connecting to MongoDB, if necessary.");

    public static final Field PASSWORD = Field.create("mongodb.password")
            .withDisplayName("Password")
            .withType(Type.PASSWORD)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withDescription("Password to be used when connecting to MongoDB, if necessary.");

    public static final Field MONGODB_POLL_INTERVAL_MS = Field.create("mongodb.poll.interval.ms")
            .withDisplayName("Replica membership poll interval (ms)")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(30_000L)
            .withValidation(Field::isPositiveInteger)
            .withDescription("Interval for looking for new, removed, or changed replica sets, given in milliseconds. Defaults to 30 seconds (30,000 ms).");

    public static final Field SSL_ENABLED = Field.create("mongodb.ssl.enabled")
            .withDisplayName("Enable SSL connection to MongoDB")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(false)
            .withValidation(Field::isBoolean)
            .withDescription("Should connector use SSL to connect to MongoDB instances");

    public static final Field SSL_ALLOW_INVALID_HOSTNAMES = Field.create("mongodb.ssl.invalid.hostname.allowed")
            .withDisplayName("Allow invalid hostnames for SSL connection")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(false)
            .withValidation(Field::isBoolean)
            .withDescription("Whether invalid host names are allowed when using SSL. If true the connection will not prevent man-in-the-middle attacks");

    public static final Field SSL_KEYSTORE = Field.create("mongodb.ssl.keystore")
            .withDisplayName("SSL Keystore")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("The location of the key store file. "
                    + "This is optional and can be used for two-way authentication between the client and the MongoDB Server.");

    public static final Field SSL_KEYSTORE_PASSWORD = Field.create("mongodb.ssl.keystore.password")
            .withDisplayName("SSL Keystore Password")
            .withType(Type.PASSWORD)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The password for the key store file. "
                    + "This is optional and only needed if 'mongodb.ssl.keystore' is configured.");

    public static final Field SSL_KEYSTORE_TYPE = Field.create("mongodb.ssl.keystore.type")
            .withDisplayName("SSL Keystore Type")
            .withType(Type.STRING)
            .withDefault("PKCS12")
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The type of key store file. "
                    + "This is optional and only needed if 'mongodb.ssl.keystore' is configured.");

    public static final Field SSL_TRUSTSTORE = Field.create("mongodb.ssl.truststore")
            .withDisplayName("SSL Truststore")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("The location of the trust store file for the server certificate verification.");

    public static final Field SSL_TRUSTSTORE_PASSWORD = Field.create("mongodb.ssl.truststore.password")
            .withDisplayName("SSL Truststore Password")
            .withType(Type.PASSWORD)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The password for the trust store file. "
                    + "Used to check the integrity of the truststore, and unlock the truststore.");

    public static final Field SSL_TRUSTSTORE_TYPE = Field.create("mongodb.ssl.truststore.type")
            .withDisplayName("SSL Keystore Type")
            .withType(Type.STRING)
            .withDefault("PKCS12")
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The type of trust store file. "
                    + "This is optional and only needed if 'mongodb.ssl.truststore' is configured.");

    public static final Field CONNECT_TIMEOUT_MS = Field.create("mongodb.connect.timeout.ms")
            .withDisplayName("Connect Timeout MS")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(10_000)
            .withDescription("The connection timeout, given in milliseconds. Defaults to 10 seconds (10,000 ms).");

    public static final Field AUTH_SOURCE = Field.create("mongodb.authsource")
            .withDisplayName("Credentials Database")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(ADMIN_DATABASE_NAME)
            .withDescription("Database containing user credentials.");

    public static final Field SERVER_SELECTION_TIMEOUT_MS = Field.create("mongodb.server.selection.timeout.ms")
            .withDisplayName("Server selection timeout MS")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(30_000)
            .withDescription("The server selection timeout, given in milliseconds. Defaults to 10 seconds (10,000 ms).");

    public static final Field SOCKET_TIMEOUT_MS = Field.create("mongodb.socket.timeout.ms")
            .withDisplayName("Socket timeout MS")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(0)
            .withDescription("The socket timeout, given in milliseconds. Defaults to 0 ms.");

    public static final Field HEARTBEAT_FREQUENCY_MS = Field.create("mongodb.heartbeat.frequency.ms")
            .withDisplayName("Heartbeat frequency ms")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(10_000)
            .withDescription("The frequency that the cluster monitor attempts to reach each server. Defaults to 10 seconds (10,000 ms).");

    public static final Field AUTH_PROVIDER_CLASS = Field.create("mongodb.authentication.class")
            .withDisplayName("Authentication Provider Custom Class")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDefault(DefaultMongoDbAuthProvider.class.getName())
            .withDescription(
                    "This class must implement the 'MongoDbAuthProvider' interface and is called on each app boot to provide the MongoDB credentials from the provided config.");

    /**
     * A comma-separated list of regular expressions that match the databases to be monitored.
     * Must not be used with {@link #DATABASE_EXCLUDE_LIST}.
     */
    public static final Field DATABASE_INCLUDE_LIST = Field.create("database.include.list")
            .withDisplayName("Include Databases")
            .withType(Type.LIST)
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .withValidation(MongoDbConnectorConfig::validateListOfRegexesOrLiterals)
            .withDescription("A comma-separated list of regular expressions or literals that match the database names for which changes are to be captured");

    /**
     * A comma-separated list of regular expressions that match the databases to be excluded.
     * Must not be used with {@link #DATABASE_INCLUDE_LIST}.
     */
    public static final Field DATABASE_EXCLUDE_LIST = Field.create("database.exclude.list")
            .withDisplayName("Exclude Databases")
            .withType(Type.LIST)
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .withValidation(MongoDbConnectorConfig::validateListOfRegexesOrLiterals, MongoDbConnectorConfig::validateDatabaseExcludeList)
            .withDescription("A comma-separated list of regular expressions or literals that match the database names for which changes are to be excluded");

    /**
     * A comma-separated list of regular expressions that match the fully-qualified namespaces of collections to be monitored.
     * Fully-qualified namespaces for collections are of the form {@code <databaseName>.<collectionName>}.
     * Must not be used with {@link #COLLECTION_EXCLUDE_LIST}.
     */
    public static final Field COLLECTION_INCLUDE_LIST = Field.create("collection.include.list")
            .withDisplayName("Include Collections")
            .withType(Type.LIST)
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .withValidation(MongoDbConnectorConfig::validateListOfRegexesOrLiterals)
            .withDescription("A comma-separated list of regular expressions or literals that match the collection names for which changes are to be captured");

    /**
     * A comma-separated list of regular expressions that match the fully-qualified namespaces of collections to be excluded from
     * monitoring. Fully-qualified namespaces for collections are of the form {@code <databaseName>.<collectionName>}.
     * Must not be used with {@link #COLLECTION_INCLUDE_LIST}.
     */
    public static final Field COLLECTION_EXCLUDE_LIST = Field.create("collection.exclude.list")
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withValidation(MongoDbConnectorConfig::validateListOfRegexesOrLiterals, MongoDbConnectorConfig::validateCollectionExcludeList)
            .withInvisibleRecommender()
            .withDescription("A comma-separated list of regular expressions or literals that match the collection names for which changes are to be excluded");

    public static final Field FILTERS_MATCH_MODE = Field.create("filters.match.mode")
            .withDisplayName("Database and collection include/exclude match mode")
            .withEnum(FiltersMatchMode.class, FiltersMatchMode.REGEX)
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The mode used by the aggregation pipeline to match events based on included/excluded database and collection names"
                    + "Options include: "
                    + "'regex' (the default) Database and collection includes/excludes are evaluated as regular expressions; "
                    + "'literal' Database and collection includes/excludes are evaluated as comma-separated list of string literals; ");

    /**
     * A comma-separated list of the fully-qualified names of fields that should be excluded from change event message values.
     * Fully-qualified names for fields are of the form {@code
     * <databaseName>.<collectionName>.<fieldName>.<nestedFieldName>}, where {@code <databaseName>} and
     * {@code <collectionName>} may contain the wildcard ({@code *}) which matches any characters.
     */
    public static final Field FIELD_EXCLUDE_LIST = Field.create("field.exclude.list")
            .withDisplayName("Exclude Fields")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.FILTERS))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withValidation(MongoDbConnectorConfig::validateFieldExcludeList)
            .withDescription("A comma-separated list of the fully-qualified names of fields that should be excluded from change event message values");

    /**
     * A comma-separated list of the fully-qualified replacements of fields that should be used to rename fields in change
     * event message values. Fully-qualified replacements for fields are of the form {@code
     * <databaseName>.<collectionName>.<fieldName>.<nestedFieldName>:<newNestedFieldName>}, where
     * {@code <databaseName>} and {@code <collectionName>} may contain the wildcard ({@code *}) which matches
     * any characters, the colon character ({@code :}) is used to determine rename mapping of field.
     */
    public static final Field FIELD_RENAMES = Field.create("field.renames")
            .withDisplayName("Rename Fields")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withValidation(MongoDbConnectorConfig::validateFieldRenamesList)
            .withDescription("A comma-separated list of the fully-qualified replacements of fields that" +
                    " should be used to rename fields in change event message values. Fully-qualified replacements" +
                    " for fields are of the form databaseName.collectionName.fieldName.nestedFieldName:newNestedFieldName," +
                    " where databaseName and collectionName may contain the wildcard (*) which matches any characters," +
                    " the colon character (:) is used to determine rename mapping of field.");

    /**
     * @deprecated Use {@link #CAPTURE_MODE_PRE_IMAGE} and {@link #CAPTURE_MODE_POST_IMAGE} instead.
     */
    @Deprecated
    public static final Field CAPTURE_MODE = Field.create("capture.mode")
            .withDisplayName("Capture mode")
            .withEnum(CaptureMode.class, CaptureMode.CHANGE_STREAMS_UPDATE_FULL)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Deprecated. Use capture.mode.pre.image and capture.mode.post.image instead. "
                    + "The method used to capture changes from MongoDB server. "
                    + "Options include: "
                    + "'change_streams' to capture changes via MongoDB Change Streams, update events do not contain full documents; "
                    + "'change_streams_update_full' (the default) to capture changes via MongoDB Change Streams, update events contain full documents");

    /**
     * @deprecated Use {@link #CAPTURE_MODE_POST_IMAGE} instead.
     */
    @Deprecated
    public static final Field CAPTURE_MODE_FULL_UPDATE_TYPE = Field.create("capture.mode.full.update.type")
            .withDisplayName("Capture mode full update type")
            .withEnum(FullUpdateType.class, FullUpdateType.LOOKUP)
            .withValidation(MongoDbConnectorConfig::validateRequiredPostImage)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Deprecated. Use capture.mode.post.image instead. "
                    + "The method used to perform full update lookups. "
                    + "Options include: "
                    + "'lookup' (the default) use separate lookup to get the updated document; "
                    + "'post_image' use MongoDB post images when available; "
                    + "'post_image_required' require MongoDB post images and fail if unavailable. "
                    + "Post images require MongoDB 6.0 or newer and must be enabled on the collection. "
                    + "With regex filters and deployment or database capture scope, required images can be needed for events from excluded collections.");

    public static final Field CAPTURE_MODE_POST_IMAGE = Field.create("capture.mode.post.image")
            .withDisplayName("Capture mode post-image policy")
            .withEnum(PostImageMode.class, PostImageMode.LOOKUP)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Controls how to retrieve the full document after an update. "
                    + "'off' does not request the updated document; "
                    + "'lookup' (the default) uses a separate lookup; "
                    + "'post_image' requests MongoDB post-images when available; "
                    + "'post_image_required' fails if a post-image is unavailable. "
                    + "Post-images require MongoDB 6.0 or newer and must be enabled on the collection. "
                    + "With regex filters and deployment or database capture scope, required images can be needed for events from excluded collections. "
                    + "When explicitly set, this property takes precedence over capture.mode and capture.mode.full.update.type.");

    public static final Field CAPTURE_MODE_PRE_IMAGE = Field.create("capture.mode.pre.image")
            .withDisplayName("Capture mode pre-image policy")
            .withEnum(PreImageMode.class, PreImageMode.OFF)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Controls how to retrieve the document before a change. "
                    + "'off' (the default) does not request pre-images; "
                    + "'when_available' requests MongoDB pre-images when available; "
                    + "'required' fails if a pre-image is unavailable. "
                    + "Pre-images require MongoDB 6.0 or newer and must be enabled on the collection. "
                    + "With regex filters and deployment or database capture scope, required images can be needed for events from excluded collections. "
                    + "When explicitly set, this property takes precedence over capture.mode.");

    public static final Field JSON_SERIALIZATION_MODE = Field.create("json.serialization.mode")
            .withDisplayName("JSON serialization mode")
            .withEnum(JsonSerializationMode.class, JsonSerializationMode.LEGACY)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Controls the Extended JSON serialization mode used for MongoDB event payload fields. "
                    + "Options include: "
                    + "'legacy' (the default) uses MongoDB Extended JSON v1 strict mode for full document fields and MongoDB Extended JSON v2 relaxed mode for update fields. "
                    + "'strict' uses MongoDB Extended JSON v1 strict mode. "
                    + "'extended' uses MongoDB Extended JSON v2 canonical mode. "
                    + "'relaxed' uses MongoDB Extended JSON v2 relaxed mode.");

    public static final Field CHANGE_EVENT_KEY_MODE = Field.create("change.event.key.mode")
            .withDisplayName("Change event key mode")
            .withEnum(ChangeEventKeyMode.class, ChangeEventKeyMode.ID)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Controls which part of the document is used as the change event key. "
                    + "Options include: "
                    + "'id' (the default) uses only the '_id' field; "
                    + "'document_key' uses the change stream 'documentKey', which for a sharded collection is the shard key "
                    + "followed by '_id' and is therefore unique across the whole cluster. "
                    + "Note that enabling 'document_key' changes the emitted record keys, and that the key of a document "
                    + "changes if sharding is enabled on a collection that already contains data.");

    public static final Field CAPTURE_START_OP_TIME = Field.create("capture.start.op.time")
            .withDisplayName("Capture from operation time")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(-1L)
            .withValidation(MongoDbConnectorConfig::validateStartOpTime)
            .withDescription("If no existing offset is detected, Debezium will start streaming from the given packed BSON timestamp. "
                    + "Cannot be used with capture.start.timestamp unless set to -1 (disabled).");

    public static final Field CAPTURE_START_TIMESTAMP = Field.create("capture.start.timestamp")
            .withDisplayName("Capture from timestamp")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(MongoDbConnectorConfig::validateStartTimestamp)
            .withDescription("If no existing offset is detected, Debezium will start streaming from this timestamp. "
                    + "Accepts integer Unix seconds, ISO-8601 with a UTC offset and whole-second precision, "
                    + "or a BSON timestamp in Extended JSON format. "
                    + "Cannot be used with capture.start.op.time unless that property is set to -1 (disabled).");

    public static final Field CAPTURE_SCOPE = Field.create("capture.scope")
            .withDisplayName("Capture scope")
            .withEnum(CaptureScope.class, CaptureScope.DEPLOYMENT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The scope of captured changes. "
                    + "Options include: "
                    + "'deployment' (the default) to capture changes from the entire MongoDB deployment; "
                    + "'database' to capture changes from a specific MongoDB database"
                    + "'collection' to capture changes from a specific MongoDB collection");

    public static final Field CAPTURE_TARGET = Field.create("capture.target")
            .withDisplayName("Capture target")
            .withType(Type.STRING)
            .withValidation(MongoDbConnectorConfig::validateCaptureTarget)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The target to capture changes from. "
                    + "For 'database' scope, this is the database name. "
                    + "For 'collection' scope, this is the collection name as <databaseName>.<collectionName>.");

    protected static final Field TASK_ID = Field.create("mongodb.task.id")
            .withDescription("Internal use only")
            .withDefault(0)
            .withValidation(Field::isInteger)
            .withInvisibleRecommender();

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode")
            .withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("The criteria for running a snapshot upon startup of the connector. "
                    + "Select one of the following snapshot options: "
                    + "'initial' (default):  If the connector does not detect any offsets for the logical server name, it runs a snapshot that captures the current full state of the configured tables. After the snapshot completes, the connector begins to stream changes from the oplog. "
                    + "'never': The connector does not run a snapshot. Upon first startup, the connector immediately begins reading from the beginning of the oplog.");

    public static final Field SNAPSHOT_FILTER_QUERY_BY_COLLECTION = Field.create("snapshot.collection.filter.overrides")
            .withDisplayName("Snapshot collection filter overrides")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("This property contains a comma-separated list of <dbName>.<collectionName>, for which "
                    + " the initial snapshot may be a subset of data present in the data source. The subset would be defined"
                    + " by mongodb filter query specified as value for property snapshot.collection.filter.override.<dbname>.<collectionName>");

    public static final Field CURSOR_MAX_AWAIT_TIME_MS = Field.create("cursor.max.await.time.ms")
            .withDisplayName("Server's oplog streaming cursor max await time")
            .withType(Type.INT)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("The maximum processing time in milliseconds to wait for the oplog cursor to process a single poll request");

    /**
     * Change stream pipeline stages that cannot be used in {@link #CURSOR_PIPELINE}, mapped to the reason reported to the user.
     */
    private static final Map<String, String> UNSUPPORTED_CURSOR_PIPELINE_STAGES = Map.of(
            "$changeStream", "the connector opens the change stream itself; to start streaming from a specific time, use '"
                    + CAPTURE_START_OP_TIME.name() + "' or '" + CAPTURE_START_TIMESTAMP.name() + "'");

    public static final Field CURSOR_PIPELINE = Field.create("cursor.pipeline")
            .withDisplayName("Pipeline stages applied to the change stream cursor")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(MongoDbConnectorConfig::validateChangeStreamPipeline)
            .withDescription("Applies processing to change events as part of the the standard MongoDB aggregation stream pipeline. " +
                    "A pipeline is a MongoDB aggregation pipeline composed of instructions to the database to filter or transform data. " +
                    "This can be used customize the data that the connector consumes. " +
                    "Note that this comes after the internal pipelines used to support the connector (e.g. filtering database and collection names).");

    public static final Field CURSOR_PIPELINE_ORDER = Field.create("cursor.pipeline.order")
            .withDisplayName("Change stream cursor pipeline order")
            .withEnum(CursorPipelineOrder.class, CursorPipelineOrder.INTERNAL_FIRST)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The order used to construct the effective MongoDB aggregation stream pipeline "
                    + "Options include: "
                    + "'internal_first' (the default) Internal stages defined by the connector are applied first; "
                    + "'user_first' Stages defined by the 'cursor.pipeline' property are applied first; "
                    + "'user_only' Stages defined by the 'cursor.pipeline' property will replace internal stages defined by the connector; ");

    public static final Field CURSOR_OVERSIZE_HANDLING_MODE = Field.create("cursor.oversize.handling.mode")
            .withDisplayName("Oversize document handling mode")
            .withEnum(OversizeHandlingMode.class, OversizeHandlingMode.FAIL)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("The strategy used to handle change events for documents exceeding specified BSON size. "
                    + "Options include: "
                    + "'fail' (the default) the connector fails if the total size of change event exceed the maximum BSON size"
                    + "'skip' any change events for documents exceeding the maximum size will be ignored"
                    + "'split' change events exceeding the maximum BSON size will be split using the $changeStreamSplitLargeEvent aggregation");

    public static final Field CURSOR_OVERSIZE_SKIP_THRESHOLD = Field.create("cursor.oversize.skip.threshold")
            .withDisplayName("Oversize document skip threshold")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDefault(0)
            .withValidation(MongoDbConnectorConfig::validateOversizeSkipThreshold)
            .withDescription("The maximum allowed size of the stored document for which change events are processed. "
                    + "This includes both, the size before and after database operation, "
                    + "more specifically this limits the size of fullDocument and fullDocumentBeforeChange filed of MongoDB change events.");

    public static final Field CURSOR_BUFFER_MAX_EVENTS = Field.create("cursor.buffer.max.events")
            .withDisplayName("Change stream cursor buffer maximum events")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("The maximum number of change stream events that the connector prefetches from MongoDB and holds in memory "
                    + "before they are placed into the change event queue. "
                    + "Buffered events are fully decoded documents and are not counted by 'max.queue.size.in.bytes', "
                    + "so lowering this value limits memory usage when capturing large documents. "
                    + "If not set or set to '0', the value of 'max.batch.size' is used.");

    public static final Field CURSOR_BUFFER_MAX_BYTES = Field.create("cursor.buffer.max.bytes")
            .withDisplayName("Change stream cursor buffer maximum size in bytes")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withDefault(0L)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("The maximum approximate size in bytes of the change stream events that the connector prefetches from MongoDB "
                    + "and holds in memory before they are placed into the change event queue. "
                    + "The size of each event is estimated from its decoded documents. "
                    + "This limit applies in addition to 'cursor.buffer.max.events'. "
                    + "Defaults to 0, which means the feature is not enabled.");

    public static final Field TOPIC_NAMING_STRATEGY = Field.create("topic.naming.strategy")
            .withDisplayName("Topic naming strategy class")
            .withType(Type.CLASS)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("The name of the TopicNamingStrategy class that should be used to determine the topic name " +
                    "for data change, schema change, transaction, heartbeat event etc.")
            .withDefault(DefaultTopicNamingStrategy.class.getName());

    public static final Field SOURCE_INFO_STRUCT_MAKER = CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER
            .withDefault(MongoDbSourceInfoStructMaker.class.getName());

    public static final Field QUERY_FETCH_SIZE = CommonConnectorConfig.QUERY_FETCH_SIZE
            .withDisplayName("Change stream cursor batch size")
            .withDescription("The maximum number of change stream documents returned in each batch from MongoDB. "
                    + "A value of '0' uses the server default batch size.");

    private static final ConfigDefinition CONFIG_DEFINITION = CommonConnectorConfig.CONFIG_DEFINITION.edit()
            .name("MongoDB")
            .excluding(CommonConnectorConfig.QUERY_FETCH_SIZE, CommonConnectorConfig.TOPIC_NAMING_STRATEGY)
            .group(Field.Group.CONNECTION, CONNECTION_STRING, ALLOW_OFFSET_INVALIDATION, USER, PASSWORD, AUTH_SOURCE, CONNECT_TIMEOUT_MS,
                    HEARTBEAT_FREQUENCY_MS, SOCKET_TIMEOUT_MS, SERVER_SELECTION_TIMEOUT_MS, MONGODB_POLL_INTERVAL_MS, SSL_ENABLED, SSL_ALLOW_INVALID_HOSTNAMES,
                    CURSOR_MAX_AWAIT_TIME_MS)
            .group(Field.Group.CONNECTION_ADVANCED, AUTH_PROVIDER_CLASS)
            .group(Field.Group.CONNECTION_ADVANCED_SSL, SSL_KEYSTORE, SSL_KEYSTORE_PASSWORD, SSL_KEYSTORE_TYPE, SSL_TRUSTSTORE, SSL_TRUSTSTORE_PASSWORD,
                    SSL_TRUSTSTORE_TYPE)
            .group(Field.Group.FILTERS, DATABASE_INCLUDE_LIST, DATABASE_EXCLUDE_LIST, COLLECTION_INCLUDE_LIST, COLLECTION_EXCLUDE_LIST, FIELD_EXCLUDE_LIST, FIELD_RENAMES,
                    SNAPSHOT_FILTER_QUERY_BY_COLLECTION, FILTERS_MATCH_MODE)
            .group(Field.Group.CONNECTOR, TOPIC_PREFIX, TOPIC_NAMING_STRATEGY, SNAPSHOT_MODE, CAPTURE_MODE, CAPTURE_MODE_POST_IMAGE, CAPTURE_MODE_PRE_IMAGE,
                    CAPTURE_SCOPE, CAPTURE_TARGET, JSON_SERIALIZATION_MODE, CHANGE_EVENT_KEY_MODE,
                    SCHEMA_NAME_ADJUSTMENT_MODE, SOURCE_INFO_STRUCT_MAKER, CAPTURE_START_OP_TIME, CAPTURE_START_TIMESTAMP)
            .group(Field.Group.CONNECTOR_ADVANCED, QUERY_FETCH_SIZE, CURSOR_PIPELINE, CURSOR_PIPELINE_ORDER, CURSOR_OVERSIZE_HANDLING_MODE,
                    CURSOR_OVERSIZE_SKIP_THRESHOLD, CURSOR_BUFFER_MAX_EVENTS, CURSOR_BUFFER_MAX_BYTES,
                    CAPTURE_MODE_FULL_UPDATE_TYPE)
            .create();

    /**
     * The set of {@link Field}s defined as part of this configuration.
     */
    public static Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

    public static ConfigDef configDef() {
        return CONFIG_DEFINITION.configDef();
    }

    private final SnapshotMode snapshotMode;
    private final BsonTimestamp startOperationTime;
    private final CaptureMode captureMode;
    private final JsonSerializationMode jsonSerializationMode;
    private final FullUpdateType captureModeFullUpdateType;
    private final PreImageMode captureModePreImage;
    private final PostImageMode captureModePostImage;
    private final CaptureScope captureScope;
    private final String captureTarget;
    private final boolean offsetInvalidationAllowed;
    private final int snapshotMaxThreads;
    private final int cursorMaxAwaitTimeMs;
    private final ConnectionString connectionString;
    private final String user;
    private final String password;
    private final String authSource;
    private MongoDbAuthProvider authProvider;
    private final boolean sslEnabled;
    private final boolean sslAllowInvalidHostnames;
    private final String sslKeyStore;
    private final String sslKeyStorePassword;
    private final String sslKeyStoreType;
    private final String sslTrustStore;
    private final String sslTrustStorePassword;
    private final String sslTrustStoreType;
    private final int connectTimeoutMs;
    private final int heartbeatFrequencyMs;
    private final int socketTimeoutMs;
    private final int serverSelectionTimeoutMs;
    private final CursorPipelineOrder cursorPipelineOrder;
    private final OversizeHandlingMode oversizeHandlingMode;
    private final FiltersMatchMode filtersMatchMode;
    private final int oversizeSkipThreshold;
    private final int cursorBufferMaxEvents;
    private final long cursorBufferMaxBytes;
    private final ChangeEventKeyMode changeEventKeyMode;

    public MongoDbConnectorConfig(Configuration config) {
        super(config, DEFAULT_SNAPSHOT_FETCH_SIZE);

        // Connection configuration
        this.sslEnabled = config.getBoolean(MongoDbConnectorConfig.SSL_ENABLED);
        this.sslAllowInvalidHostnames = config.getBoolean(MongoDbConnectorConfig.SSL_ALLOW_INVALID_HOSTNAMES);
        this.sslKeyStore = config.getString(MongoDbConnectorConfig.SSL_KEYSTORE);
        this.sslKeyStorePassword = config.getString(MongoDbConnectorConfig.SSL_KEYSTORE_PASSWORD);
        this.sslKeyStoreType = config.getString(MongoDbConnectorConfig.SSL_KEYSTORE_TYPE);
        this.sslTrustStore = config.getString(MongoDbConnectorConfig.SSL_TRUSTSTORE);
        this.sslTrustStorePassword = config.getString(MongoDbConnectorConfig.SSL_TRUSTSTORE_PASSWORD);
        this.sslTrustStoreType = config.getString(MongoDbConnectorConfig.SSL_TRUSTSTORE_TYPE);

        this.connectTimeoutMs = config.getInteger(MongoDbConnectorConfig.CONNECT_TIMEOUT_MS);
        this.heartbeatFrequencyMs = config.getInteger(MongoDbConnectorConfig.HEARTBEAT_FREQUENCY_MS);
        this.socketTimeoutMs = config.getInteger(MongoDbConnectorConfig.SOCKET_TIMEOUT_MS);
        this.serverSelectionTimeoutMs = config.getInteger(MongoDbConnectorConfig.SERVER_SELECTION_TIMEOUT_MS);
        this.connectionString = resolveConnectionString(config);
        this.user = config.getString(MongoDbConnectorConfig.USER);
        this.password = config.getString(MongoDbConnectorConfig.PASSWORD);
        this.authSource = config.getString(MongoDbConnectorConfig.AUTH_SOURCE);

        // Other configuration
        String snapshotModeValue = config.getString(MongoDbConnectorConfig.SNAPSHOT_MODE);
        this.snapshotMode = SnapshotMode.parse(snapshotModeValue, MongoDbConnectorConfig.SNAPSHOT_MODE.defaultValueAsString());

        try {
            this.startOperationTime = resolveStartOperationTime(config);
        }
        catch (IllegalArgumentException e) {
            throw new ConfigException(CAPTURE_START_TIMESTAMP.name(), config.getString(CAPTURE_START_TIMESTAMP), e.getMessage());
        }

        String captureModeValue = config.getString(MongoDbConnectorConfig.CAPTURE_MODE);
        this.captureMode = CaptureMode.parse(captureModeValue, MongoDbConnectorConfig.CAPTURE_MODE.defaultValueAsString());
        String fullUpdateTypeValue = config.getString(MongoDbConnectorConfig.CAPTURE_MODE_FULL_UPDATE_TYPE);
        this.captureModeFullUpdateType = FullUpdateType.parse(fullUpdateTypeValue, MongoDbConnectorConfig.CAPTURE_MODE_FULL_UPDATE_TYPE.defaultValueAsString());
        this.captureModePreImage = config.hasKey(CAPTURE_MODE_PRE_IMAGE)
                ? PreImageMode.parse(config.getString(CAPTURE_MODE_PRE_IMAGE))
                : captureMode.isIncludePreImage() ? PreImageMode.WHEN_AVAILABLE : PreImageMode.OFF;
        this.captureModePostImage = config.hasKey(CAPTURE_MODE_POST_IMAGE)
                ? PostImageMode.parse(config.getString(CAPTURE_MODE_POST_IMAGE))
                : captureMode.isFullUpdate() ? PostImageMode.parse(captureModeFullUpdateType.getValue()) : PostImageMode.OFF;
        if (config.hasKey(CAPTURE_MODE)) {
            LOGGER.warn("Configuration property '{}' is deprecated. Use '{}' and '{}' instead.",
                    CAPTURE_MODE.name(), CAPTURE_MODE_PRE_IMAGE.name(), CAPTURE_MODE_POST_IMAGE.name());
        }
        if (config.hasKey(CAPTURE_MODE_FULL_UPDATE_TYPE)) {
            LOGGER.warn("Configuration property '{}' is deprecated. Use '{}' instead.",
                    CAPTURE_MODE_FULL_UPDATE_TYPE.name(), CAPTURE_MODE_POST_IMAGE.name());
        }

        String jsonSerializationModeValue = config.getString(MongoDbConnectorConfig.JSON_SERIALIZATION_MODE);
        this.jsonSerializationMode = JsonSerializationMode.parse(jsonSerializationModeValue, MongoDbConnectorConfig.JSON_SERIALIZATION_MODE.defaultValueAsString());

        this.offsetInvalidationAllowed = config.getBoolean(ALLOW_OFFSET_INVALIDATION);

        String captureScopeValue = config.getString(MongoDbConnectorConfig.CAPTURE_SCOPE);
        this.captureScope = CaptureScope.parse(captureScopeValue, MongoDbConnectorConfig.CAPTURE_SCOPE.defaultValueAsString());
        this.captureTarget = config.getString(MongoDbConnectorConfig.CAPTURE_TARGET);

        String cursorPipelineOrderValue = config.getString(MongoDbConnectorConfig.CURSOR_PIPELINE_ORDER);
        this.cursorPipelineOrder = CursorPipelineOrder.parse(cursorPipelineOrderValue, MongoDbConnectorConfig.CURSOR_PIPELINE_ORDER.defaultValueAsString());

        String oversizeHandlingModeValue = config.getString(MongoDbConnectorConfig.CURSOR_OVERSIZE_HANDLING_MODE);
        this.oversizeHandlingMode = OversizeHandlingMode.parse(oversizeHandlingModeValue, MongoDbConnectorConfig.CURSOR_OVERSIZE_HANDLING_MODE.defaultValueAsString());
        this.oversizeSkipThreshold = config.getInteger(CURSOR_OVERSIZE_SKIP_THRESHOLD);
        this.cursorBufferMaxEvents = config.getInteger(CURSOR_BUFFER_MAX_EVENTS, 0);
        this.cursorBufferMaxBytes = config.getLong(CURSOR_BUFFER_MAX_BYTES);

        String filterMatchModeValue = config.getString(MongoDbConnectorConfig.FILTERS_MATCH_MODE);
        this.filtersMatchMode = FiltersMatchMode.parse(filterMatchModeValue, MongoDbConnectorConfig.FILTERS_MATCH_MODE.defaultValueAsString());

        this.snapshotMaxThreads = resolveSnapshotMaxThreads(config);
        this.cursorMaxAwaitTimeMs = config.getInteger(MongoDbConnectorConfig.CURSOR_MAX_AWAIT_TIME_MS, 0);

        String changeEventKeyModeValue = config.getString(MongoDbConnectorConfig.CHANGE_EVENT_KEY_MODE);
        this.changeEventKeyMode = ChangeEventKeyMode.parse(changeEventKeyModeValue, MongoDbConnectorConfig.CHANGE_EVENT_KEY_MODE.defaultValueAsString());
    }

    private static int validateChangeStreamPipeline(Configuration config, Field field, ValidationOutput problems) {
        String value = config.getString(field);

        final ChangeStreamPipeline pipeline;
        try {
            pipeline = new ChangeStreamPipeline(value);
        }
        catch (Exception e) {
            problems.accept(field, value, "Change stream pipeline JSON is invalid: " + e.getMessage());
            return 1;
        }

        int count = 0;
        for (final var stage : pipeline.getStages()) {
            for (final var stageName : stage.toBsonDocument().keySet()) {
                final var reason = UNSUPPORTED_CURSOR_PIPELINE_STAGES.get(stageName);
                if (reason != null) {
                    problems.accept(field, value, "Change stream pipeline stage '" + stageName + "' is not supported: " + reason);
                    count++;
                }
            }
        }
        return count;
    }

    private static int validateOversizeSkipThreshold(Configuration config, Field field, ValidationOutput problems) {
        String mode = config.getString(CURSOR_OVERSIZE_HANDLING_MODE);
        int value = config.getInteger(CURSOR_OVERSIZE_SKIP_THRESHOLD);

        if (OversizeHandlingMode.SKIP.getValue().equals(mode) && value <= 0) {
            problems.accept(field, value, "Invalid threshold value for skipped document size");
            return 1;
        }

        return 0;
    }

    private static int validateFieldExcludeList(Configuration config, Field field, ValidationOutput problems) {
        int problemCount = 0;
        String fieldExcludeList = config.getString(FIELD_EXCLUDE_LIST);

        if (fieldExcludeList != null) {
            for (String excludeField : PATTERN_SPILT.split(fieldExcludeList)) {
                if (!FIELD_EXCLUDE_LIST_PATTERN.asPredicate().test(excludeField)) {
                    problems.accept(FIELD_EXCLUDE_LIST, excludeField, excludeField + " has invalid format (expecting " + QUALIFIED_FIELD_EXCLUDE_LIST_PATTERN + ")");
                    problemCount++;
                }
            }
        }
        return problemCount;
    }

    private static int validateFieldRenamesList(Configuration config, Field field, ValidationOutput problems) {
        int problemCount = 0;
        String fieldRenamesList = config.getString(FIELD_RENAMES);

        if (fieldRenamesList != null) {
            for (String renameField : PATTERN_SPILT.split(fieldRenamesList)) {
                if (!FIELD_RENAMES_PATTERN.asPredicate().test(renameField)) {
                    problems.accept(FIELD_EXCLUDE_LIST, renameField, renameField + " has invalid format (expecting " + QUALIFIED_FIELD_RENAMES_PATTERN + ")");
                    problemCount++;
                }
            }
        }
        return problemCount;
    }

    private static int validateListOfRegexesOrLiterals(Configuration configuration, Field field, ValidationOutput problems) {
        var matchMode = configuration.getString(FILTERS_MATCH_MODE);

        if (matchMode != null && matchMode.equals(FiltersMatchMode.REGEX.getValue())) {
            return Field.isListOfRegex(configuration, field, problems);
        }

        var value = configuration.getString(field);
        var list = Strings.listOf(value, v -> v.split(","), String::trim);

        if (list.stream().anyMatch(String::isEmpty)) {
            problems.accept(field, value, field.name() + " contains empty values");
            return 1;
        }

        return 0;
    }

    private static int validateCollectionExcludeList(Configuration config, Field field, ValidationOutput problems) {
        return ConnectorConfigValidationHelper.validateExcludeField(config, COLLECTION_INCLUDE_LIST, COLLECTION_EXCLUDE_LIST, problems);
    }

    private static int validateDatabaseExcludeList(Configuration config, Field field, ValidationOutput problems) {
        return ConnectorConfigValidationHelper.validateExcludeField(config, DATABASE_INCLUDE_LIST, DATABASE_EXCLUDE_LIST, problems);
    }

    private static int validateStartOpTime(Configuration config, Field field, ValidationOutput problems) {
        if (hasConflictingStartTimes(config)) {
            problems.accept(field, config.getString(field), "Cannot be configured together with '" + CAPTURE_START_TIMESTAMP.name() + "'");
            return 1;
        }
        return 0;
    }

    private static int validateStartTimestamp(Configuration config, Field field, ValidationOutput problems) {
        try {
            resolveStartOperationTime(config);
            return 0;
        }
        catch (IllegalArgumentException e) {
            problems.accept(field, config.getString(field), e.getMessage());
            return 1;
        }
    }

    private static boolean hasConflictingStartTimes(Configuration config) {
        return !Strings.isNullOrBlank(config.getString(CAPTURE_START_TIMESTAMP))
                && !CAPTURE_START_OP_TIME.defaultValue().equals(config.getLong(CAPTURE_START_OP_TIME));
    }

    private static BsonTimestamp resolveStartOperationTime(Configuration config) {
        if (hasConflictingStartTimes(config)) {
            throw new IllegalArgumentException("Cannot be configured together with '" + CAPTURE_START_OP_TIME.name() + "'");
        }
        final var value = config.getString(CAPTURE_START_TIMESTAMP);
        if (!Strings.isNullOrBlank(value)) {
            return BsonTimestampParser.parse(value);
        }
        final var operationTime = config.getLong(CAPTURE_START_OP_TIME);
        return !CAPTURE_START_OP_TIME.defaultValue().equals(operationTime) ? new BsonTimestamp(operationTime) : null;
    }

    private static int validateRequiredPostImage(Configuration config, Field field, ValidationOutput problems) {
        if (config.hasKey(CAPTURE_MODE_POST_IMAGE)) {
            return 0;
        }
        final var mode = CaptureMode.parse(config.getString(CAPTURE_MODE), CAPTURE_MODE.defaultValueAsString());
        if (FullUpdateType.parse(config.getString(field)) == FullUpdateType.POST_IMAGE_REQUIRED && mode != null && !mode.isFullUpdate()) {
            problems.accept(field, config.getString(field), "Required post-images need a capture.mode that retrieves full documents");
            return 1;
        }
        return 0;
    }

    private static int validateCaptureTarget(Configuration config, Field field, ValidationOutput problems) {
        var value = config.getString(field);
        var scope = CaptureScope.parse(config.getString(CAPTURE_SCOPE), CAPTURE_SCOPE.defaultValueAsString());

        if (scope == null) {
            // An invalid capture.scope value is reported by the capture.scope field validation
            return 0;
        }

        switch (scope) {
            case DEPLOYMENT:
                if (value != null) {
                    LOGGER.warn("Config property '{}' will be ignored due to {}={}", field.name(), CAPTURE_SCOPE.name(), scope.getValue());
                }
                return 0;
            case DATABASE:
                if (value == null) {
                    problems.accept(field, null, "The '" + field.name() + "' property must be set to a database name when '"
                            + CAPTURE_SCOPE.name() + "' is '" + scope.getValue() + "'");
                    return 1;
                }
                return 0;
            case COLLECTION:
            default:
                final String[] parts = value == null ? null : value.split("\\.");
                if (parts == null || parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
                    problems.accept(field, value, "The '" + field.name() + "' property must be set to '<databaseName>.<collectionName>' when '"
                            + CAPTURE_SCOPE.name() + "' is '" + scope.getValue() + "'");
                    return 1;
                }
                return 0;
        }
    }

    public SnapshotMode getSnapshotMode() {
        return snapshotMode;
    }

    @Override
    public Optional<EnumeratedValue> getSnapshotLockingMode() {
        return Optional.empty();
    }

    /**
     * @return the legacy capture mode requested by configuration
     * @deprecated Use {@link #getCaptureModePreImage()} and {@link #getCaptureModePostImage()} instead.
     */
    @Deprecated
    public CaptureMode getCaptureMode() {
        return captureMode;
    }

    public Optional<BsonTimestamp> startAtOperationTime() {
        return Optional.ofNullable(startOperationTime);
    }

    /**
     * @return the legacy full update type requested by configuration
     * @deprecated Use {@link #getCaptureModePostImage()} instead.
     */
    @Deprecated
    public FullUpdateType getCaptureModeFullUpdateType() {
        return captureModeFullUpdateType;
    }

    public PostImageMode getCaptureModePostImage() {
        return captureModePostImage;
    }

    public PreImageMode getCaptureModePreImage() {
        return captureModePreImage;
    }

    public JsonSerializationMode getJsonSerializationMode() {
        return jsonSerializationMode;
    }

    public CaptureScope getCaptureScope() {
        return captureScope;
    }

    public Optional<String> getCaptureTarget() {
        return Optional.ofNullable(captureTarget);
    }

    public boolean isOffsetInvalidationAllowed() {
        return offsetInvalidationAllowed;
    }

    public ConnectionString getConnectionString() {
        return connectionString;
    }

    public String getUser() {
        return user;
    }

    public String getPassword() {
        return password;
    }

    public String getAuthSource() {
        return authSource;
    }

    public int getCursorMaxAwaitTimeMs() {
        return cursorMaxAwaitTimeMs;
    }

    public synchronized MongoDbAuthProvider getAuthProvider() {
        if (authProvider == null) {
            authProvider = getConfig().getInstance(AUTH_PROVIDER_CLASS, MongoDbAuthProvider.class);
        }
        return authProvider;
    }

    public boolean isSslEnabled() {
        return sslEnabled;
    }

    public boolean isSslAllowInvalidHostnames() {
        return sslAllowInvalidHostnames;
    }

    public Optional<Path> getSslKeyStore() {
        return Optional.ofNullable(sslKeyStore)
                .filter(not(Strings::isNullOrBlank))
                .map(Path::of);
    }

    public char[] getSslKeyStorePassword() {
        return sslKeyStorePassword != null ? sslKeyStorePassword.toCharArray() : null;
    }

    public String getSslKeyStoreType() {
        return sslKeyStoreType;
    }

    public Optional<Path> getSslTrustStore() {
        return Optional.ofNullable(sslTrustStore)
                .filter(not(Strings::isNullOrBlank))
                .map(Path::of);
    }

    public char[] getSslTrustStorePassword() {
        return sslTrustStorePassword != null ? sslTrustStorePassword.toCharArray() : null;
    }

    public String getSslTrustStoreType() {
        return sslTrustStoreType;
    }

    public int getConnectTimeoutMs() {
        return connectTimeoutMs;
    }

    public int getHeartbeatFrequencyMs() {
        return heartbeatFrequencyMs;
    }

    public int getSocketTimeoutMs() {
        return socketTimeoutMs;
    }

    public int getServerSelectionTimeoutMs() {
        return serverSelectionTimeoutMs;
    }

    public int getCursorMaxAwaitTime() {
        return cursorMaxAwaitTimeMs;
    }

    public CursorPipelineOrder getCursorPipelineOrder() {
        return cursorPipelineOrder;
    }

    public OversizeHandlingMode getOversizeHandlingMode() {
        return oversizeHandlingMode;
    }

    public int getOversizeSkipThreshold() {
        return oversizeSkipThreshold;
    }

    /**
     * Returns the maximum number of change stream events held in the prefetch buffer.
     *
     * @return the configured buffer capacity, or {@link #getMaxBatchSize()} if not configured
     */
    public int getCursorBufferMaxEvents() {
        return cursorBufferMaxEvents > 0 ? cursorBufferMaxEvents : getMaxBatchSize();
    }

    public long getCursorBufferMaxBytes() {
        return cursorBufferMaxBytes;
    }

    public FiltersMatchMode getFiltersMatchMode() {
        return filtersMatchMode;
    }

    public ChangeEventKeyMode getChangeEventKeyMode() {
        return changeEventKeyMode;
    }

    @Override
    public int getSnapshotMaxThreads() {
        return snapshotMaxThreads;
    }

    @Override
    protected SourceInfoStructMaker<? extends AbstractSourceInfo> getSourceInfoStructMaker(Version version) {
        return getSourceInfoStructMaker(SOURCE_INFO_STRUCT_MAKER, Module.name(), Module.version(), this);
    }

    public Map<DataCollectionId, String> getSnapshotFilterQueryByCollection() {
        String collectionList = getConfig().getString(SNAPSHOT_FILTER_QUERY_BY_COLLECTION);

        if (collectionList == null) {
            return Collections.emptyMap();
        }

        Map<DataCollectionId, String> snapshotFilterQueryByCollection = new HashMap<>();

        for (String collection : collectionList.split(",")) {
            snapshotFilterQueryByCollection.put(
                    CollectionId.parse(collection),
                    getConfig().getString(
                            new StringBuilder().append(SNAPSHOT_FILTER_QUERY_BY_COLLECTION).append(".")
                                    .append(collection).toString()));
        }

        return Collections.unmodifiableMap(snapshotFilterQueryByCollection);

    }

    @Override
    public boolean supportsOperationFiltering() {
        return true;
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }

    private static int resolveSnapshotMaxThreads(Configuration config) {
        return config.getInteger(SNAPSHOT_MAX_THREADS);
    }

    @Override
    public Optional<String[]> parseSignallingMessage(Struct value, String fieldName) {
        final String event = value.getString(fieldName);
        if (event == null) {
            LOGGER.warn("Field {} part of signal '{}' is missing", fieldName, value);
            return Optional.empty();
        }
        final Document fields = Document.parse(event);
        if (fields.size() != 3) {
            LOGGER.warn("The signal event '{}' should have 3 fields but has {}", event, fields.size());
            return Optional.empty();
        }
        final String[] result = new String[3];
        int idx = 0;
        for (Object fieldValue : fields.values()) {
            if (fieldValue instanceof Document document) {
                result[idx++] = document.toJson();
            }
            else {
                result[idx++] = fieldValue.toString();
            }
        }
        return Optional.of(result);
    }

    @Override
    public boolean isSignalDataCollection(DataCollectionId dataCollectionId) {
        final CollectionId id = (CollectionId) dataCollectionId;
        return getSignalingDataCollectionIds().stream()
                .map(CollectionId::parse)
                .anyMatch(signalId -> Objects.equals(signalId, id));
    }
}
