/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.config;

import static io.debezium.config.CommonConnectorConfig.DRIVER_CONFIG_PREFIX;
import static io.debezium.config.CommonConnectorConfig.TOPIC_PREFIX;
import static io.debezium.config.ConfigurationNames.DATABASE_CONFIG_PREFIX;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.COLUMN_EXCLUDE_LIST;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.COLUMN_INCLUDE_LIST;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.HOSTNAME;
import static io.debezium.relational.RelationalDatabaseConnectorConfig.MSG_KEY_COLUMNS;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.StreamSupport;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.function.Predicates;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.util.Collect;

/**
 * @author Randall Hauch
 *
 */
public class ConfigurationTest {

    private Configuration config;

    @BeforeEach
    public void beforeEach() {
        config = Configuration.create().with("A", "a")
                .with("B", "b")
                .with("1", 1)
                .build();
    }

    @Test
    public void shouldConvertFromProperties() {
        Properties props = new Properties();
        props.setProperty("A", "a");
        props.setProperty("B", "b");
        props.setProperty("1", "1");
        config = Configuration.from(props);
        assertThat(config.getString("A")).isEqualTo("a");
        assertThat(config.getString("B")).isEqualTo("b");
        assertThat(config.getString("1")).isEqualTo("1");
        assertThat(config.getInteger("1")).isEqualTo(1); // converts
        assertThat(config.getBoolean("1")).isNull(); // not a boolean
    }

    @Test
    public void shouldTrimWhenConvertingFromProperties() {
        Properties props = new Properties();
        props.setProperty("A ", "a");
        config = Configuration.from(props);
        assertThat(config.getString("A")).isEqualTo("a");
    }

    @Test
    @FixFor("debezium/dbz#2493")
    public void getListShouldFallBackToFieldDefault() {
        final Field field = Field.create("list.field").withDefault("a,b,c");

        // getList(Field) must apply the field's default when the key is absent, the same way
        // getString(Field) and the other Field-based accessors do.
        assertThat(Configuration.empty().getList(field)).containsExactly("a", "b", "c");
        assertThat(Configuration.empty().getString(field)).isEqualTo("a,b,c");

        // An explicitly configured value still takes precedence and is split and trimmed.
        config = Configuration.create().with("list.field", "x, y").build();
        assertThat(config.getList(field)).containsExactly("x", "y");
    }

    @Test
    @FixFor("debezium/dbz#2493")
    public void getStringsShouldFallBackToFieldDefault() {
        final Field field = Field.create("strings.field").withDefault("a,b,c");

        // getStrings(Field, regex) must apply the field's default when the key is absent, the same way
        // getString(Field) and getList(Field) do.
        assertThat(Configuration.empty().getStrings(field, ",")).containsExactly("a", "b", "c");

        // An explicitly configured value still takes precedence.
        config = Configuration.create().with("strings.field", "x,y").build();
        assertThat(config.getStrings(field, ",")).containsExactly("x", "y");
    }

    /**
     * Test verifying that a Configuration object cannot be modified after creation.
     */
    @Test
    @FixFor("DBZ-3514")
    public void shouldNotBeModifiedAfterCreation() {
        // GIVEN a list of configuration properties
        Properties props = new Properties();
        props.setProperty("1", "one");
        props.setProperty("2", "two");

        // WHEN a configuration object is created from the properties list
        config = Configuration.from(props);

        // THEN changes to the properties list does not change the configuration object.
        props.setProperty("1", "newValue");
        assertThat(config.getString("1")).isEqualTo("one");
    }

    @Test
    public void shouldCreateInternalFields() {
        config = Configuration.create().with(Field.createInternal("a"), "a1").build();
        assertThat(config.getString("internal.a")).isEqualTo("a1");
    }

    @Test
    @FixFor("DBZ-1962")
    public void shouldThrowValidationOnDuplicateOldColumnFilterConfiguration() {
        config = Configuration.create()
                .with(COLUMN_INCLUDE_LIST, ".+aa")
                .with(COLUMN_EXCLUDE_LIST, ".+bb")
                .build();

        List<String> errorMessages = config.validate(Field.setOf(COLUMN_EXCLUDE_LIST)).get(COLUMN_EXCLUDE_LIST.name()).errorMessages();
        assertThat(errorMessages).isNotEmpty();
        assertThat(errorMessages.get(0))
                .isEqualTo(Field.validationOutput(COLUMN_EXCLUDE_LIST, RelationalDatabaseConnectorConfig.COLUMN_INCLUDE_LIST_ALREADY_SPECIFIED_ERROR_MSG));
    }

    @Test
    @FixFor("DBZ-1962")
    public void shouldThrowValidationOnDuplicateColumnFilterConfiguration() {
        config = Configuration.create()
                .with("column.include.list", ".+aa")
                .with("column.exclude.list", ".+bb")
                .build();

        List<String> errorMessages = config.validate(Field.setOf(COLUMN_EXCLUDE_LIST)).get(COLUMN_EXCLUDE_LIST.name()).errorMessages();
        assertThat(errorMessages).isNotEmpty();
        assertThat(errorMessages.get(0))
                .isEqualTo(Field.validationOutput(COLUMN_EXCLUDE_LIST, RelationalDatabaseConnectorConfig.COLUMN_INCLUDE_LIST_ALREADY_SPECIFIED_ERROR_MSG));
    }

    @Test
    public void shouldAllowNewColumnFilterIncludeListConfiguration() {
        config = Configuration.create()
                .with("column.include.list", ".+aa")
                .build();

        List<String> errorMessages = config.validate(Field.setOf(COLUMN_EXCLUDE_LIST)).get(COLUMN_EXCLUDE_LIST.name()).errorMessages();
        assertThat(errorMessages).isEmpty();
        errorMessages = config.validate(Field.setOf(COLUMN_INCLUDE_LIST)).get(COLUMN_INCLUDE_LIST.name()).errorMessages();
        assertThat(errorMessages).isEmpty();
    }

    @Test
    public void shouldAllowNewColumnFilterExcludeListConfiguration() {
        config = Configuration.create()
                .with("column.exclude.list", ".+bb")
                .build();

        List<String> errorMessages = config.validate(Field.setOf(COLUMN_EXCLUDE_LIST)).get(COLUMN_EXCLUDE_LIST.name()).errorMessages();
        assertThat(errorMessages).isEmpty();
    }

    @Test
    public void shouldCallFunctionOnEachMatchingFieldUsingRegex() {
        config = Configuration.create()
                .with("column.truncate.to.-10.chars", "should-not-be-matched")
                .with("column.truncate.to.10.chars", "10-chars")
                .with("column.truncate.to.20.chars", "20-chars")
                .with("column.mask.with.20.chars", "20-mask")
                .with("column.mask.with.0.chars", "0-mask")
                .with("column.mask.with.chars", "should-not-be-matched")
                .build();

        // Use a regex that captures an integer using a regex group ...
        AtomicInteger counter = new AtomicInteger();
        config.forEachMatchingFieldNameWithInteger("column\\.truncate\\.to\\.(\\d+)\\.chars", (value, n) -> {
            counter.incrementAndGet();
            assertThat(value).isEqualTo(Integer.toString(n) + "-chars");
        });
        assertThat(counter.get()).isEqualTo(2);

        // Use a regex that captures an integer using a regex group ...
        counter.set(0);
        config.forEachMatchingFieldNameWithInteger("column.mask.with.(\\d+).chars", (value, n) -> {
            counter.incrementAndGet();
            assertThat(value).isEqualTo(Integer.toString(n) + "-mask");
        });
        assertThat(counter.get()).isEqualTo(2);

        // Use a regex that matches the name but also uses a regex group ...
        counter.set(0);
        config.forEachMatchingFieldName("column.mask.with.(\\d+).chars", (name, value) -> {
            counter.incrementAndGet();
            assertThat(name).startsWith("column.mask.with.");
            assertThat(name).endsWith(".chars");
            assertThat(value).endsWith("-mask");
        });
        assertThat(counter.get()).isEqualTo(2);

        // Use a regex that matches all of our fields ...
        counter.set(0);
        config.forEachMatchingFieldName("column.*", (name, value) -> {
            counter.incrementAndGet();
            assertThat(name).startsWith("column.");
            assertThat(name).endsWith(".chars");
            assertThat(value).isNotNull();
        });
        assertThat(counter.get()).isEqualTo(6);
    }

    @Test
    public void shouldMaskPasswords() {
        Pattern p = Pattern.compile(".*password$", Pattern.CASE_INSENSITIVE);
        assertThat(p.matcher("password").matches()).isTrue();
        assertThat(p.matcher("otherpassword").matches()).isTrue();

        config = Configuration.create()
                .with("column.password", "warning")
                .with("column.Password.this.is.not", "value")
                .with("column.truncate.to.20.chars", "20-chars")
                .with("column.mask.with.20.chars", "20-mask")
                .with("column.mask.with.0.chars", "0-mask")
                .with("column.mask.with.chars", "should-not-be-matched")
                .build();
        assertThat(config.withMaskedPasswords().toString().contains("warning")).isFalse();
        assertThat(config.toString().contains("warning")).isFalse();
        assertThat(config.withMaskedPasswords().getString("column.password")).isEqualTo("********");
        assertThat(config.getString("column.password")).isEqualTo("warning");
    }

    @Test
    @FixFor("debezium/dbz#27")
    public void shouldMaskConnectionString() {
        config = Configuration.create()
                .with("eventhubs.connectionstring",
                        "Endpoint=sb://eh-namespace.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=abc123secret")
                .with("mongodb.connection.string", "mongodb://user:secretpass@host:27017/")
                .build();
        assertThat(config.withMaskedPasswords().getString("eventhubs.connectionstring")).isEqualTo("********");
        assertThat(config.withMaskedPasswords().getString("mongodb.connection.string")).isEqualTo("********");
        assertThat(config.withMaskedPasswords().toString().contains("SharedAccessKey")).isFalse();
        assertThat(config.withMaskedPasswords().toString().contains("secretpass")).isFalse();
        assertThat(config.getString("eventhubs.connectionstring")).contains("SharedAccessKey=abc123secret");
    }

    /**
     * On Amazon RDS we'll see INSERT (sic!) statements for a heartbeat table in the DDL even stream, they should
     * be filtered out by default (the reason being that those statements are sent using STATEMENT binlog format,
     * which is just applied for that session emitting those statements).
     */
    @Test
    @FixFor({ "DBZ-469", "DBZ-7271" })
    public void defaultDdlFilterShouldFilterOutRdsHeartbeatInsert() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("INSERT INTO mysql.rds_heartbeat2(id, value) values (1,1510678117058) ON DUPLICATE KEY UPDATE value = 1510678117058")).isTrue();
        assertThat(ddlFilter.test("INSERT INTO rds_heartbeat2(id, value) values (1,1510678117058) ON DUPLICATE KEY UPDATE value = 1510678117058")).isTrue();
    }

    @Test
    @FixFor("DBZ-661")
    public void defaultDdlFilterShouldFilterOutFlushRelayLogs() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("FLUSH RELAY LOGS")).isTrue();
    }

    @Test
    @FixFor("DBZ-1492")
    public void defaultDdlFilterShouldFilterOutRdsSysinfoStatements() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("DELETE FROM mysql.rds_sysinfo where name = 'innodb_txn_key'")).isTrue();
        assertThat(ddlFilter.test("INSERT INTO mysql.rds_sysinfo(name, value) values ('innodb_txn_key','Thu Sep 19 19:38:23 UTC 2019')")).isTrue();
    }

    @Test
    @FixFor("DBZ-1775")
    public void defaultDdlFilterShouldFilterOutRdsMonitorStatements() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("DELETE FROM mysql.rds_monitor")).isTrue();
    }

    @Test
    @FixFor("DBZ-3762")
    public void defaultDdlFilterShouldFilterOutMySqlInlineComments() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("# Dummy event replacing event type 160")).isTrue();
        assertThat(ddlFilter.test("    # Dummy event with leading white space characters")).isTrue();
        // Other statements which don't contain comments only or e.g. Postgres JSON filter by path shouldn't be removed.
        assertThat(ddlFilter.test("INSERT INTO test(id) VALUES (1001); # test insert")).isFalse();
        assertThat(ddlFilter.test("SELECT '[1, 2, 3]'::JSONB #> '{1}';")).isFalse();
    }

    @Test
    @FixFor("DBZ-5709")
    public void customDdlFilterShouldFilterOutMySqlCreateViewStatements() {
        String customDdlFilter = Configuration.create().with(SchemaHistory.DDL_FILTER, "CREATE.*VIEW.*")
                .build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(customDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        String createView = "create algorithm=undefined definer=`bi_rw`@`172.29.%` sql security definer view \n" +
                "v_some_table as (\n" +
                "with a as (select * from some_table) \n" +
                "select * from a\n" +
                ");";
        assertThat(ddlFilter.test(createView)).isTrue();
    }

    @Test
    @FixFor("DBZ-6840")
    public void defaultDdlFilterShouldNotFilterMariaDBComments() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("# Create the new ENTITY table which will be the parent of all other resource tables.\n" +
                "CREATE TABLE IF NOT EXISTS ENTITY (\n" +
                " ID BIGINT AUTO_INCREMENT PRIMARY KEY,\n" +
                " ENTITY_UUID VARCHAR(255) NOT NULL,\n" +
                " ENTITY_TYPE VARCHAR(255) NULL,\n" +
                " CREATED_ON DATETIME(6)  NULL,\n" +
                " UPDATED_ON DATETIME(6)  NULL,\n" +
                " CREATED_BY VARCHAR(255) NULL,\n" +
                " UPDATED_BY VARCHAR(255) NULL,\n" +
                " CONSTRAINT UI_ENTITY_UUID UNIQUE (ENTITY_UUID)\n" +
                ")")).isFalse();
    }

    @Test
    @FixFor("DBZ-1015")
    public void testMsgKeyColumnsField() {
        List<String> errorList;
        // null : ok
        config = Configuration.create().build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // empty field: error
        config = Configuration.create().with(MSG_KEY_COLUMNS, "").build();
        errorList = config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages();
        assertThat(errorList.get(0)).isEqualTo(Field.validationOutput(MSG_KEY_COLUMNS, "Must not be empty"));
        // field: ok
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // field: ok
        config = Configuration.create().with(MSG_KEY_COLUMNS, " t1:C1 ").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // field: ok
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1,C2").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // field: ok
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1,C2;t2:C1,C2").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // field: ok
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1;(.*).t2:C1,C2").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
        // field: invalid format
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1,t2").build();
        errorList = config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages();
        assertThat(errorList.get(0))
                .isEqualTo(Field.validationOutput(MSG_KEY_COLUMNS, "t1,t2 has an invalid format (expecting '^\\s*([^:]+):([^:,]+(,[^:,]+)*)\\s*$')"));
    }

    @Test
    @FixFor("DBZ-2957")
    public void testMsgKeyColumnsFieldRegexValidation() {
        List<String> errorList;
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1;(.*).t2:C1,C2;").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();

        // field : invalid format
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1;(.*).t2:C1,C2;t3.C1;").build();
        errorList = config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages();
        assertThat(errorList.get(0))
                .isEqualTo(Field.validationOutput(MSG_KEY_COLUMNS, "t3.C1 has an invalid format (expecting '^\\s*([^:]+):([^:,]+(,[^:,]+)*)\\s*$')"));

        // field : invalid format
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1;(.*).t2:C1,C2;t3;").build();
        errorList = config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages();
        assertThat(errorList.get(0))
                .isEqualTo(Field.validationOutput(MSG_KEY_COLUMNS, "t3 has an invalid format (expecting '^\\s*([^:]+):([^:,]+(,[^:,]+)*)\\s*$')"));

        // field : invalid format
        config = Configuration.create().with(MSG_KEY_COLUMNS, "t1:C1;foobar").build();
        errorList = config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages();
        assertThat(errorList.get(0))
                .isEqualTo(Field.validationOutput(MSG_KEY_COLUMNS, "foobar has an invalid format (expecting '^\\s*([^:]+):([^:,]+(,[^:,]+)*)\\s*$')"));

        config = Configuration.create().with(MSG_KEY_COLUMNS, "dbo.Sourcing Id Master:id").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();

        config = Configuration.create().with(MSG_KEY_COLUMNS, "dbo.Sourcing Id Master:id,name").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();

        // field: ok - column name with spaces
        config = Configuration.create().with(MSG_KEY_COLUMNS, "dbo.table:column id").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();

        // field: ok - mixed column names with and without spaces
        config = Configuration.create().with(MSG_KEY_COLUMNS, "dbo.table:id,column name,pk").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();

        config = Configuration.create().with(MSG_KEY_COLUMNS, "inventory.customers:pk1,pk2;dbo.My Table:column id;(.*).purchaseorders:pk3,pk4").build();
        assertThat(config.validate(Field.setOf(MSG_KEY_COLUMNS)).get(MSG_KEY_COLUMNS.name()).errorMessages()).isEmpty();
    }

    @Test
    @FixFor("DBZ-3427")
    public void testServerNameValidation() {
        List<String> errorList;
        config = Configuration.create().with(TOPIC_PREFIX, "server_11").build();
        assertThat(config.validate(Field.setOf(TOPIC_PREFIX)).get(TOPIC_PREFIX.name()).errorMessages()).isEmpty();

        config = Configuration.create().with(TOPIC_PREFIX, "server-12").build();
        assertThat(config.validate(Field.setOf(TOPIC_PREFIX)).get(TOPIC_PREFIX.name()).errorMessages()).isEmpty();

        config = Configuration.create().with(TOPIC_PREFIX, "server.12").build();
        assertThat(config.validate(Field.setOf(TOPIC_PREFIX)).get(TOPIC_PREFIX.name()).errorMessages()).isEmpty();

        config = Configuration.create().with(TOPIC_PREFIX, "server@X").build();
        errorList = config.validate(Field.setOf(TOPIC_PREFIX)).get(TOPIC_PREFIX.name()).errorMessages();
        assertThat(errorList.get(0))
                .isEqualTo(
                        Field.validationOutput(TOPIC_PREFIX, "server@X has invalid format (only the underscore, hyphen, dot and alphanumeric characters are allowed)"));
    }

    @Test
    @FixFor("DBZ-6156")
    public void testHostnameValidation() {
        config = Configuration.create().with(HOSTNAME, "").build();
        assertThat(config.validate(Field.setOf(HOSTNAME)).get(HOSTNAME.name()).errorMessages().get(0))
                .isEqualTo("The 'database.hostname' value is invalid: A value is required");

        List<String> invalidHostnames = Collect.arrayListOf("~hostname", "hostname@", "host-*-name", "(hostname)", "hostname?inject_parameter=1234");
        String errorMessage = " has invalid format (only the underscore, hyphen, dot and alphanumeric characters are allowed)";
        invalidHostnames.stream().forEach(hostname -> {
            config = Configuration.create().with(HOSTNAME, hostname).build();
            List<String> errorList = config.validate(Field.setOf(HOSTNAME)).get(HOSTNAME.name()).errorMessages();
            assertThat(errorList.get(0)).isEqualTo(Field.validationOutput(HOSTNAME, hostname + errorMessage));
        });
    }

    @Test
    @FixFor("DBZ-5801")
    public void testConfigurationMerge() {
        config = Configuration.create()
                .with("database.hostname", "server1")
                .with("driver.user", "mysqluser")
                .build();

        Configuration dbConfig = config
                .subset(DATABASE_CONFIG_PREFIX, true)
                .merge(config.subset(DRIVER_CONFIG_PREFIX, true));

        assertThat(dbConfig.keys().size()).isEqualTo(2);
        assertThat(dbConfig.getString("user")).isEqualTo("mysqluser");
    }

    @Test
    @FixFor("DBZ-6864")
    public void defaultDdlFilterShouldFilterOutRdsSetStatements() {
        String defaultDdlFilter = Configuration.create().build().getString(SchemaHistory.DDL_FILTER);
        Predicate<String> ddlFilter = Predicates.includes(defaultDdlFilter, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
        assertThat(ddlFilter.test("SET STATEMENT max_statement_time=60 FOR DELETE FROM mysql.rds_sysinfo where name = 'innodb_txn_key'")).isTrue();
        assertThat(ddlFilter.test(
                "SET STATEMENT max_statement_time=60 FOR INSERT INTO mysql.rds_heartbeat2(id, value) values (1,1692866524004) ON DUPLICATE KEY UPDATE value = 1692866524004"))
                .isTrue();
    }

    @Test
    public void shouldCorrectlyValidatePresenceOfDependantsBasedOnParentValue() {
        Field parent = Field.create("auth_type")
                .withDescription("Authorization type")
                .withDefault("NONE")
                .withAllowedValues(Set.of("NONE", "BASIC", "SSL"))
                .withDependents("BASIC", DependentFieldMatcher.exact("username"))
                .withDependents("SSL", DependentFieldMatcher.exact("ssl.protocol"));
        Field dependent = Field.create("username")
                .withDescription("Username for basic authentication")
                .required();
        Field sslProtocol = Field.create("ssl.protocol");

        ConfigDefinition configDef = ConfigDefinition.editor()
                .name("test-connector")
                .group(Field.Group.CONNECTOR, parent, dependent, sslProtocol)
                .create();

        config = Configuration.create()
                .with(parent, "BASIC")
                .with(dependent, "")
                .build();

        List<String> errorMessages = config.validate(Field.setOf(configDef.all())).get(dependent.name()).errorMessages();
        assertThat(errorMessages).isNotEmpty();
        assertThat(errorMessages.get(0))
                .isEqualTo("username is required when auth_type is BASIC.");
    }

    @Test
    @FixFor("debezium/dbz#3415")
    public void shouldReportAnInvalidDependentOfSeveralFieldsOnce() {
        config = Configuration.create().with(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST, "app.(t1").build();

        List<String> problems = new ArrayList<>();
        boolean valid = config.validateAndRecord(List.of(RelationalDatabaseConnectorConfig.SCHEMA_INCLUDE_LIST,
                RelationalDatabaseConnectorConfig.DATABASE_INCLUDE_LIST, RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST), problems::add);

        assertThat(valid).isFalse();
        assertThat(problems).singleElement().asString().startsWith("The 'table.include.list' value 'app.(t1' is invalid");
    }

    @Test
    public void shouldCorrectlyCheckOnlyRequiredDependants() {
        // Create fields with matchers
        Field parent = Field.create("auth_type")
                .withDescription("Authorization type")
                .withDefault("NONE")
                .withAllowedValues(Set.of("NONE", "BASIC", "SSL"))
                .withDependents("BASIC", DependentFieldMatcher.exact("username", "password", "not_required"))
                .withDependents("SSL", DependentFieldMatcher.exact("ssl.protocol"));
        Field username = Field.create("username")
                .withDescription("Username for basic authentication")
                .required();
        Field password = Field.create("password")
                .withDescription("Password for basic authentication")
                .required();
        Field notRequired = Field.create("not_required")
                .withDescription("Just a not required property");
        Field sslProtocol = Field.create("ssl.protocol");

        // Create ConfigDefinition to trigger pattern resolution
        ConfigDefinition configDef = ConfigDefinition.editor()
                .name("test-connector")
                .group(Field.Group.CONNECTOR, parent, username, password, notRequired, sslProtocol)
                .create();

        config = Configuration.create()
                .with(parent, "BASIC")
                .with(password, "")
                .build();

        Map<String, ConfigValue> validationResult = config.validate(Field.setOf(configDef.all()));

        assertThat(validationResult.get(username.name()).errorMessages()).isNotEmpty();
        assertThat(validationResult.get(username.name()).errorMessages().get(0))
                .isEqualTo("username is required when auth_type is BASIC.");

        assertThat(validationResult.get(password.name()).errorMessages()).isNotEmpty();
        assertThat(validationResult.get(password.name()).errorMessages().get(0))
                .isEqualTo("password is required when auth_type is BASIC.");

        assertThat(validationResult.get(notRequired.name()).errorMessages()).isEmpty();
    }

    @Test
    public void shouldResolvePatternBasedDependentsUsingPrefix() {
        // Create a parent field that uses prefix matching for dependents
        Field connectorAdapter = Field.create("connector.adapter")
                .withDescription("Connector adapter type")
                .withDefault("LogMiner")
                .withAllowedValues(Set.of("LogMiner", "XStream"))
                .withDependents("LogMiner", DependentFieldMatcher.withPrefix("log.mining."))
                .withDependents("XStream", DependentFieldMatcher.exact("xstream.server.name"));

        // Create several fields with the log.mining. prefix
        Field logMiningStrategy = Field.create("log.mining.strategy").required();
        Field logMiningBatchSize = Field.create("log.mining.batch.size").required();
        Field logMiningBufferType = Field.create("log.mining.buffer.type").required();
        Field xstreamServer = Field.create("xstream.server.name").required();
        Field otherField = Field.create("other.property");

        // Create ConfigDefinition to trigger pattern resolution
        ConfigDefinition configDef = ConfigDefinition.editor()
                .name("test-connector")
                .group(Field.Group.CONNECTOR, connectorAdapter, logMiningStrategy, logMiningBatchSize,
                        logMiningBufferType, xstreamServer, otherField)
                .create();

        // Get the resolved field from ConfigDefinition
        Field resolvedAdapter = StreamSupport.stream(configDef.all().spliterator(), false)
                .filter(f -> f.name().equals("connector.adapter"))
                .findFirst()
                .orElseThrow();

        // Verify that the prefix pattern matched all log.mining.* fields
        List<String> logMinerDependents = resolvedAdapter.dependents("LogMiner");
        assertThat(logMinerDependents).containsExactlyInAnyOrder(
                "log.mining.batch.size",
                "log.mining.buffer.type",
                "log.mining.strategy");

        // Verify that exact matcher works for XStream
        assertThat(resolvedAdapter.dependents("XStream"))
                .containsExactly("xstream.server.name");

        // Test validation when LogMiner is selected but a required log.mining field is missing
        config = Configuration.create()
                .with(connectorAdapter, "LogMiner")
                .with(logMiningStrategy, "") // Empty value for required field
                .with(logMiningBatchSize, "1000")
                .build();

        Map<String, ConfigValue> validationResult = config.validate(Field.setOf(configDef.all()));

        // Should have error for the missing required field
        assertThat(validationResult.get("log.mining.strategy").errorMessages()).isNotEmpty();
        assertThat(validationResult.get("log.mining.strategy").errorMessages().get(0))
                .isEqualTo("log.mining.strategy is required when connector.adapter is LogMiner.");

        // XStream field should not be validated when LogMiner is selected
        assertThat(validationResult.get("xstream.server.name").errorMessages()).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#2415")
    public void shouldReturnConfigValuesForDeprecatedAliases() {
        Field fieldWithAlias = Field.create("canonical.name")
                .withType(ConfigDef.Type.STRING)
                .withWidth(ConfigDef.Width.MEDIUM)
                .withImportance(ConfigDef.Importance.HIGH)
                .withDescription("A field with a deprecated alias")
                .withDeprecatedAliases("old.name");

        Field requiredField = Field.create("required.field")
                .withType(ConfigDef.Type.STRING)
                .withWidth(ConfigDef.Width.MEDIUM)
                .withImportance(ConfigDef.Importance.HIGH)
                .withDescription("A required field")
                .required();

        Field.Set fields = Field.setOf(fieldWithAlias, requiredField);

        ConfigDef configDef = new ConfigDef();
        Field.group(configDef, "test-group", fieldWithAlias, requiredField);

        Configuration config = Configuration.create()
                .with("canonical.name", "some-value")
                .build();

        Map<String, ConfigValue> results = config.validate(fields);

        // ConfigDef includes both the canonical name and the deprecated alias
        assertThat(configDef.configKeys()).containsKey("canonical.name");
        assertThat(configDef.configKeys()).containsKey("old.name");

        // Verify that validate() returns a ConfigValue for every key in ConfigDef,
        // including deprecated aliases. Kafka Connect's AbstractHerder iterates
        // all ConfigDef keys and calls configValue.errors() on each matching
        // ConfigValue; a missing entry causes an NPE (DBZ-2415).
        List<String> missingKeys = new ArrayList<>();
        for (String configKey : configDef.configKeys().keySet()) {
            if (!results.containsKey(configKey)) {
                missingKeys.add(configKey);
            }
        }
        assertThat(missingKeys)
                .as("Every ConfigDef key must have a corresponding ConfigValue from validate(), "
                        + "otherwise Kafka Connect's AbstractHerder will throw an NPE")
                .isEmpty();
    }
}
