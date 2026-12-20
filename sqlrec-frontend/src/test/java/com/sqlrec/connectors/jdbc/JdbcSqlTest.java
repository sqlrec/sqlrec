package com.sqlrec.connectors.jdbc;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.ConnectorSqlMatrix.KeyType;
import com.sqlrec.connectors.jdbc.calcite.JdbcCalciteTable;
import com.sqlrec.connectors.jdbc.config.JdbcConfig;
import com.sqlrec.connectors.jdbc.utils.JdbcDataSourceUtils;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.utils.SqlTestCase;
import com.sqlrec.utils.TableFactoryUtils;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class JdbcSqlTest {
    @Test
    void adaptsScalarAndTemporalColumns() throws Exception {
        JdbcConfig config = itemsConfig("column_types");
        config.fieldSchemas = List.of(
                new FieldSchema("id", "BIGINT"), new FieldSchema("tiny_value", "TINYINT"),
                new FieldSchema("small_value", "SMALLINT"), new FieldSchema("int_value", "INTEGER"),
                new FieldSchema("float_value", "FLOAT"), new FieldSchema("double_value", "DOUBLE"),
                new FieldSchema("amount", "DECIMAL(18, 4)"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("code", "CHAR(2)"), new FieldSchema("label", "VARCHAR(30)"),
                new FieldSchema("day_value", "DATE"), new FieldSchema("time_value", "TIME(3)"),
                new FieldSchema("event_time", "TIMESTAMP(3)"),
                new FieldSchema("zoned_time", "TIMESTAMP_LTZ(3)"));

        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE items (
                        id BIGINT PRIMARY KEY, tiny_value TINYINT, small_value SMALLINT, int_value INTEGER,
                        float_value REAL, double_value DOUBLE, amount DECIMAL(18, 4), active BOOLEAN,
                        code CHAR(2), label VARCHAR(30),
                        day_value DATE, time_value TIME(3), event_time TIMESTAMP(3),
                        zoned_time TIMESTAMP(3) WITH TIME ZONE
                    )
                    """);
            statement.execute("""
                    INSERT INTO items VALUES (
                        9007199254740993, -128, 32767, -2147483648, 1.25, -2.5,
                        12345678901234.1250, TRUE, 'AB', '电影',
                        DATE '2024-02-29', TIME '12:34:56.123', TIMESTAMP '2024-02-29 12:34:56.123',
                        TIMESTAMP WITH TIME ZONE '2024-02-29 12:34:56.123+08:00'
                    )
                    """);
            var schema = itemsSchema(config);
            new SqlTestCase("""
                    insert into items (id, active, label) values (2, false, '')
                    """, List.<Object[]>of(new Object[]{1L})).test(schema);
            new SqlTestCase("""
                    select id, tiny_value, small_value, int_value, float_value, double_value, amount, active, code, label
                    from items order by id
                    """, List.of(
                    new Object[]{2L, null, null, null, null, null, null, false, null, ""},
                    new Object[]{9007199254740993L, (byte) -128, (short) 32767, Integer.MIN_VALUE,
                            1.25d, -2.5d, new BigDecimal("12345678901234.1250"), true, "AB", "电影"})).test(schema);
            new SqlTestCase("""
                    select day_value, time_value, event_time, zoned_time from items order by id
                    """, List.of(
                    new Object[]{null, null, null, null},
                    new Object[]{Math.toIntExact(LocalDate.parse("2024-02-29").toEpochDay()), 45_296_123,
                            Instant.parse("2024-02-29T12:34:56.123Z").toEpochMilli(),
                            Instant.parse("2024-02-29T04:34:56.123Z").toEpochMilli()})).test(schema);
            new SqlTestCase("""
                    select cast(day_value as varchar), cast(event_time as varchar)
                    from items where id = 9007199254740993
                    """, List.<Object[]>of(new Object[]{"2024-02-29", "2024-02-29 12:34:56"})).test(schema);
            new SqlTestCase("""
                    select id from items where day_value = date '2024-02-29'
                        and event_time >= timestamp '2024-02-29 12:34:56.123'
                    """, List.<Object[]>of(new Object[]{9007199254740993L})).test(schema);
        }
    }

    @Test
    @Tag("integration")
    void postgresDriverBindsAndReadsTypedColumns() throws Exception {
        String host = SqlRecConfigs.DEFAULT_TEST_IP.getValue();
        checkExternalDriver(
                System.getenv().getOrDefault("META_DB_URL", "jdbc:postgresql://" + host + ":30005/sqlrec"),
                System.getenv().getOrDefault("META_DB_USER", "sqlrec"),
                System.getenv().getOrDefault("META_DB_PASSWORD", "abc123456"), "timestamp(3)");
    }

    @Test
    @Tag("integration")
    void mysqlDriverBindsAndReadsTypedColumns() throws Exception {
        String url = System.getenv("SQLREC_TEST_MYSQL_URL");
        assumeTrue(url != null && !url.isBlank(), "Set SQLREC_TEST_MYSQL_URL to run the MySQL driver contract");
        checkExternalDriver(url, System.getenv().getOrDefault("SQLREC_TEST_MYSQL_USER", "sqlrec"),
                System.getenv().getOrDefault("SQLREC_TEST_MYSQL_PASSWORD", "abc123456"), "datetime(3)");
    }

    private static void checkExternalDriver(String url, String user, String password, String timestamp)
            throws Exception {
        JdbcConfig config = itemsConfig("driver_types");
        config.url = url;
        config.username = user;
        config.password = password;
        config.tableName = "sqlrec_test_types_" + UUID.randomUUID().toString().replace("-", "");
        config.fieldSchemas = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("amount", "DECIMAL(18, 4)"),
                new FieldSchema("day_value", "DATE"),
                new FieldSchema("time_value", "TIME(3)"), new FieldSchema("event_time", "TIMESTAMP(3)"));
        try (var connection = DriverManager.getConnection(url, user, password);
             var statement = connection.createStatement()) {
            try {
                statement.execute("create table " + config.tableName
                        + " (id bigint primary key, amount decimal(18, 4),"
                        + " day_value date, time_value time(3), event_time " + timestamp + ")");
                var schema = itemsSchema(config);
                new SqlTestCase("""
                        insert into items values
                            (9007199254740993, 12345678901234.1250, date '2024-02-29',
                             time '12:34:56.123', timestamp '2024-02-29 12:34:56.123'),
                            (2, null, null, null, null)
                        """, List.<Object[]>of(new Object[]{2L})).test(schema);
                new SqlTestCase("""
                        select amount, cast(day_value as varchar), time_value,
                               cast(event_time as varchar)
                        from items where id = 9007199254740993
                        """, List.<Object[]>of(new Object[]{new BigDecimal("12345678901234.1250"),
                        "2024-02-29", 45_296_123, "2024-02-29 12:34:56"})).test(schema);
                new SqlTestCase("""
                        select id from items where day_value = date '2024-02-29'
                        and time_value = time '12:34:56.123'
                        """,
                        List.<Object[]>of(new Object[]{9007199254740993L})).test(schema);
                new SqlTestCase("select amount, day_value, event_time from items where id = 2",
                        List.<Object[]>of(new Object[]{null, null, null})).test(schema);
                new SqlTestCase("update items set event_time = timestamp '2024-03-01 00:00:00' "
                        + "where id = 9007199254740993", List.<Object[]>of(new Object[]{1L})).test(schema);
                try (var rows = statement.executeQuery("select event_time from " + config.tableName
                        + " where id = 9007199254740993")) {
                    assertTrue(rows.next());
                    assertEquals(LocalDateTime.parse("2024-03-01T00:00:00"), rows.getObject(1, LocalDateTime.class));
                }
            } finally {
                statement.execute("drop table if exists " + config.tableName);
            }
        }
    }

    @Test
    void registersJdbcTableFromDdlAndReadsPreciseTypes() throws Exception {
        try (Connection connection = openDatabase(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE typed_items (id BIGINT PRIMARY KEY, amount DECIMAL(16, 4), "
                    + "active BOOLEAN, label VARCHAR(30))");
            statement.execute("INSERT INTO typed_items VALUES "
                    + "(9007199254740993, 1234567890.1234, TRUE, '电影'), (2, NULL, FALSE, NULL)");

            String ddl = """
                    CREATE TABLE items (
                        id BIGINT,
                        amount DECIMAL(16, 4),
                        active BOOLEAN,
                        label STRING,
                        PRIMARY KEY (id) NOT ENFORCED
                    ) WITH (
                        'connector' = 'jdbc',
                        'url' = '%s',
                        'table-name' = 'typed_items',
                        'schema' = 'PUBLIC',
                        'username' = 'sa',
                        'password' = ''
                    )
                    """.formatted(connection.getMetaData().getURL() + ";MODE=PostgreSQL");
            var metadata = new SqlFileSchemaAccess(List.of(SqlRecSqlParser.parse(ddl)), List.of());
            var table = TableFactoryUtils.getTableFromHmsTable(metadata.getTable(Consts.DEFAULT_SCHEMA_NAME, "items"));
            assertNotNull(table);
            var schema = CalciteSchema.createRootSchema(false);
            schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", table);

            new SqlTestCase("select id, amount, active, label from items order by id",
                    List.of(new Object[]{2L, null, false, null},
                            new Object[]{9007199254740993L, new BigDecimal("1234567890.1234"), true, "电影"}))
                    .test(schema);
        }
    }

    @Test
    void rejectsJdbcArrayColumns() throws Exception {
        JdbcConfig config = itemsConfig("array_columns");
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"),
                new FieldSchema("tags", "ARRAY<VARCHAR>"));
        new SqlTestCase("select * from items")
                .setExpectedRootCause(new UnsupportedOperationException("JDBC does not support ARRAY columns: tags"))
                .test(itemsSchema(config));
    }

    @Test
    void groupsAndFiltersRowsFromAnOrderedSubquery() throws Exception {
        try (Connection connection = openDatabase()) {
            seedUsers(connection, "(1,'Alice',30), (2,'Bob',25), (3,'Charlie',30), (4,'Dave',20)");
            new SqlTestCase("""
                    select age, count(*) as hits
                    from (select id, age from t1 order by id limit 3) chosen
                    group by age having count(*) > 1
                    """, List.<Object[]>of(new Object[]{30, 2L})).test(jdbcSchema(connection));
        }
    }

    @Test
    void insertsUpsertsUpdatesAndDeletesRows() throws Exception {
        try (Connection connection = openDatabase()) {
            CalciteSchema schema = jdbcSchema(connection);
            new SqlTestCase("select * from t1", List.of()).test(schema);

            // insert (upsert semantics)
            new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice', 30)", null).test(schema);
            new SqlTestCase("insert into t1 (id, name, age) values (2, 'Bob', 25)", null).test(schema);
            new SqlTestCase("insert into t1 (id, name, age) values (3, 'Charlie', 35)", null).test(schema);
            new SqlTestCase("insert into t1 (id, name, age) values (3, 'Charlie', 35)", null).test(schema);

            // verify insert results
            new SqlTestCase("select * from t1 where id = 1",
                    Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);
            new SqlTestCase("select * from t1 where id = 3",
                    Collections.singletonList(new Object[]{3, "Charlie", 35})).test(schema);

            // upsert: insert with same primary key updates the row
            new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice2', 31)", null).test(schema);
            new SqlTestCase("select * from t1 where id = 1",
                    Collections.singletonList(new Object[]{1, "Alice2", 31})).test(schema);

            // delete
            new SqlTestCase("delete from t1 where id = 3", null).test(schema);
            new SqlTestCase("select * from t1 where id = 3",
                    Collections.emptyList()).test(schema);

            // Write through a second table in the same SQL schema.
            new SqlTestCase("insert into t2 (id, name, price) values (1, 'Book', 50)", null).test(schema);
            new SqlTestCase("insert into t2 (id, name, price) values (2, 'Pen', 10)", null).test(schema);

            new SqlTestCase("update t1 set name = 'Bobby' where id = 2", null).test(schema);
            new SqlTestCase("select * from t1 where id = 2",
                    Collections.singletonList(new Object[]{2, "Bobby", 25})).test(schema);
        }
    }

    @Test
    void filtersRowsAndResolvesQualifiedTableNames() throws Exception {
        try (Connection connection = openDatabase()) {
            seedUsers(connection, "(1,'Alice',30), (2,'Bob',25), (3,'Charlie',35)");
            CalciteSchema schema = jdbcSchema(connection);
            // select with filter
            new SqlTestCase("select * from t1 where age > 25 order by id",
                    Arrays.asList(new Object[]{1, "Alice", 30}, new Object[]{3, "Charlie", 35})).test(schema);

            // Exercise NULL predicates through the complete Calcite -> JDBC -> H2 path.
            // The Calcite row type is non-nullable, so this verifies both empty and non-empty
            // NULL predicate results against the real JDBC table.
            new SqlTestCase("select * from t1 where name IS NULL",
                    Collections.emptyList()).test(schema);
            new SqlTestCase("select * from t1 where name IS NOT NULL and age >= 30 order by id",
                    Arrays.asList(new Object[]{1, "Alice", 30}, new Object[]{3, "Charlie", 35})).test(schema);

            // Exercise boolean composition, negation, LIKE escaping, and an empty result.
            new SqlTestCase("select id from t1 where (age < 30 or name = 'Alice') and NOT (id = 2)",
                    Collections.singletonList(new Object[]{1})).test(schema);
            new SqlTestCase("select * from t1 where name LIKE 'A%'",
                    Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);
            new SqlTestCase("select * from t1 where name = 'nobody'", Collections.emptyList()).test(schema);

            // A qualified table name must be resolved as schema + table, not one identifier.
            new SqlTestCase("select * from qualified_users where id = 1",
                    Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);

            // select with multiple filters
            new SqlTestCase("select * from t1 where id = 2 and name = 'Bob'",
                    Collections.singletonList(new Object[]{2, "Bob", 25})).test(schema);
        }
    }

    @Test
    void joinsByPrimaryAndNonPrimaryKeys() throws Exception {
        try (Connection connection = openDatabase()) {
            seedUsers(connection, "(1,'Alice2',31), (2,'Bob',25)");
            CalciteSchema schema = jdbcSchema(connection);
            // join with local table
            new SqlTestCase("select * from t3 join t1 on t3.id = t1.id order by t3.id",
                    Arrays.asList(new Object[]{1, "Alice", 1, "Alice2", 31}, new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

            // left join
            new SqlTestCase("select * from t3 left join t1 on t3.id = t1.id order by t3.id",
                    Arrays.asList(
                            new Object[]{1, "Alice", 1, "Alice2", 31},
                            new Object[]{2, "Bob", 2, "Bob", 25},
                            new Object[]{3, "Charlie", null, null, null}
                    )).test(schema);

            // join with filter
            new SqlTestCase("select * from t3 join t1 on t3.id = t1.id where t1.name = 'Alice2'",
                    Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 31})).test(schema);

            // select with projection
            new SqlTestCase("select t1.id, t1.name from t3 join t1 on t3.id = t1.id order by t3.id",
                    Arrays.asList(new Object[]{1, "Alice2"}, new Object[]{2, "Bob"})).test(schema);

            // join on non-primary-key column
            new SqlTestCase("select * from t3 join t1 on t3.name = t1.name order by t3.id",
                    Collections.singletonList(new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

            // left join on non-primary-key column
            new SqlTestCase("select * from t3 left join t1 on t3.name = t1.name order by t3.id",
                    Arrays.asList(
                            new Object[]{1, "Alice", null, null, null},
                            new Object[]{2, "Bob", 2, "Bob", 25},
                            new Object[]{3, "Charlie", null, null, null}
                    )).test(schema);
        }
    }

    @Test
    void preservesSingleKeyFullJoinAndRejectsCorrelatedScanFilters() throws Exception {
        JdbcConfig config = itemsConfig("join_semantics");
        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT PRIMARY KEY, category INT)");
            statement.execute("INSERT INTO items VALUES (1,10), (2,10), (4,NULL), (5,30)");
            CalciteSchema schema = itemsSchema(config);
            new SqlTestCase("""
                    CACHE TABLE probes AS SELECT *
                    FROM (VALUES (1,10), (2,10), (3,20), (4,CAST(NULL AS INTEGER))) AS p(id, category)
                    """).test(schema);

            ConnectorSqlMatrix.assertCannotPlan(schema, """
                    SELECT p.id, i.id FROM probes p LEFT JOIN items i ON p.category < i.category
                    """);
            ConnectorSqlMatrix.assertCannotPlan(schema, """
                    SELECT p.id, i.id FROM probes p LEFT JOIN items i
                    ON p.category = i.category AND p.id < i.id
                    """);
            new SqlTestCase("""
                    SELECT p.id, i.id FROM probes p FULL JOIN items i ON p.category = i.category
                    ORDER BY p.id NULLS LAST, i.id
                    """, List.of(new Object[]{1, 1}, new Object[]{1, 2}, new Object[]{2, 1}, new Object[]{2, 2},
                    new Object[]{3, null}, new Object[]{4, null}, new Object[]{null, 4}, new Object[]{null, 5}))
                    .test(schema);
            ConnectorSqlMatrix.assertCannotPlan(schema, """
                    SELECT p.id FROM probes p WHERE p.category NOT IN (SELECT i.category FROM items i WHERE i.id = -1)
                    """);
            for (String predicate : List.of("EXISTS", "NOT EXISTS")) {
                String sql = """
                        SELECT p.id FROM probes p
                        WHERE %s (SELECT 1 FROM items i WHERE i.category = p.category)
                        ORDER BY p.id
                        """.formatted(predicate);
                var error = assertThrows(UnsupportedOperationException.class, () -> execute(schema, sql), sql);
                assertTrue(error.getMessage().contains("Unsupported JDBC filter operand: $cor"), error::getMessage);
            }
        }
    }

    @Test
    void insertsUpdatesAndDeletesSingleColumnRows() throws Exception {
        JdbcConfig config = itemsConfig("single_column_dml");
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"));
        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT PRIMARY KEY)");
            CalciteSchema schema = itemsSchema(config);

            assertQuery(schema, "INSERT INTO items VALUES (1), (2)", List.of(2L));
            assertQuery(schema, "INSERT INTO items SELECT id + 2 FROM items WHERE id = 1", List.of(1L));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(1, 2, 3));
            assertQuery(schema, "UPDATE items SET id = id + 10 WHERE id < 3", List.of(2L));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(3, 11, 12));
            assertQuery(schema, "DELETE FROM items WHERE id = 11", List.of(1L));
            assertQuery(schema, "UPDATE items SET id = 99 WHERE id = 11", List.of(0L));
            assertQuery(schema, "DELETE FROM items WHERE id = 11", List.of(0L));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(3, 12));
        }
    }

    @Test
    void preservesSqlSemanticsThroughPlanningAndJdbcFiltering() throws Exception {
        JdbcConfig config = new JdbcConfig();
        config.url = "jdbc:h2:mem:query_regression_" + UUID.randomUUID();
        config.tableName = "items";
        config.primaryKey = "name";
        config.primaryKeyIndex = 1;
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"),
                new FieldSchema("name", "VARCHAR"), new FieldSchema("active", "BOOLEAN"));

        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT, name VARCHAR PRIMARY KEY, active BOOLEAN)");
            statement.execute("INSERT INTO items VALUES (1,'Alice',TRUE),(2,'Bob',FALSE),"
                    + "(3,'Carol',TRUE),(NULL,'NullId',NULL)");
            CalciteSchema schema = CalciteSchema.createRootSchema(false);
            schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", new JdbcCalciteTable(config));

            assertQuery(schema, "SELECT COUNT(id) FROM items", List.of(3L));
            Map<String, List<String>> cases = Map.ofEntries(
                    Map.entry("id IS NULL", List.of("NullId")),
                    Map.entry("id=1 OR id IS NULL", List.of("Alice", "NullId")),
                    Map.entry("id BETWEEN 1 AND 2", List.of("Alice", "Bob")),
                    Map.entry("id NOT IN (1,2)", List.of("Carol")),
                    Map.entry("name IN ('Alice','Bob')", List.of("Alice", "Bob")),
                    Map.entry("active", List.of("Alice", "Carol")),
                    Map.entry("NOT active", List.of("Bob")),
                    Map.entry("active IS NOT TRUE", List.of("Bob", "NullId")),
                    Map.entry("CHAR_LENGTH(name)>3", List.of("Alice", "Carol", "NullId")),
                    Map.entry("name='Alice' OR CHAR_LENGTH(name)>3", List.of("Alice", "Carol", "NullId")),
                    Map.entry("NOT (name='Alice' OR CHAR_LENGTH(name)>3)", List.of("Bob")),
                    Map.entry("(id BETWEEN 1 AND 2) OR id IS NULL", List.of("Alice", "Bob", "NullId")));
            for (var entry : cases.entrySet()) {
                assertQuery(schema, "SELECT name FROM items WHERE " + entry.getKey() + " ORDER BY name", entry.getValue());
            }
        }
    }

    @Test
    void failedBatchInsertRollsBackEarlierRows() throws Exception {
        JdbcConfig config = itemsConfig("batch_rollback");
        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT PRIMARY KEY, category INT UNIQUE)");
            statement.execute("INSERT INTO items VALUES (1,10),(2,20)");
            CalciteSchema schema = itemsSchema(config);

            assertThrows(RuntimeException.class,
                    () -> execute(schema, "INSERT INTO items VALUES (3,30),(4,20)"));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(1, 2));

            assertQuery(schema, "INSERT INTO items VALUES (3,30),(4,40)", List.of(2L));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(1, 2, 3, 4));
        }
    }

    @Test
    void updateChangesPrimaryKeyInPlaceAndKeepsBatchAtomic() throws Exception {
        JdbcConfig config = itemsConfig("update_primary_key");
        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT PRIMARY KEY, category INT)");
            statement.execute("INSERT INTO items VALUES (1,10),(2,20),(4,40)");
            statement.execute("CREATE TABLE refs (item_id INT REFERENCES items(id) ON UPDATE CASCADE)");
            statement.execute("INSERT INTO refs VALUES (2)");
            CalciteSchema schema = itemsSchema(config);

            assertThrows(RuntimeException.class,
                    () -> execute(schema, "UPDATE items SET id = id + 2 WHERE id <= 2"));
            assertQuery(schema, "SELECT id FROM items ORDER BY id", List.of(1, 2, 4));

            assertQuery(schema, "UPDATE items SET id = 100, category = 21 WHERE id = 2", List.of(1L));
            assertQuery(schema, "SELECT id FROM items WHERE id = 2", List.of());
            assertQuery(schema, "SELECT category FROM items WHERE id = 100", List.of(21));
            try (var refs = statement.executeQuery("SELECT item_id FROM refs")) {
                assertTrue(refs.next());
                assertEquals(100, refs.getInt(1));
            }
            assertQuery(schema, "UPDATE items SET category = 30 WHERE id = 1", List.of(1L));
            assertQuery(schema, "SELECT category FROM items WHERE id = 1", List.of(30));
        }
    }

    @Test
    void updateWritesOnlySetColumnsEvenWhenTheSelectedRowIsCached() throws Exception {
        JdbcConfig config = itemsConfig("update_cached_snapshot");
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("category", "INTEGER"),
                new FieldSchema("code", "VARCHAR"), new FieldSchema("score", "INTEGER"));
        config.maxCacheSize = 10;
        config.cacheTtl = 60;
        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (id INT PRIMARY KEY, category INT, code VARCHAR, score INT)");
            statement.execute("INSERT INTO items VALUES (1, 7, 'OLD', 3)");
            CalciteSchema schema = itemsSchema(config);
            assertQuery(schema, "SELECT score FROM items WHERE id = 1", List.of(3));
            statement.execute("UPDATE items SET score = 99 WHERE id = 1");
            assertQuery(schema, "SELECT score FROM items WHERE id = 1", List.of(3));

            assertQuery(schema, "UPDATE items SET code = 'DEF', category = NULL WHERE id = 1", List.of(1L));
            try (var rows = statement.executeQuery("SELECT code, category, score FROM items WHERE id = 1")) {
                assertTrue(rows.next());
                assertEquals("DEF", rows.getString(1));
                assertEquals(null, rows.getObject(2));
                assertEquals(99, rows.getInt(3));
            }
        }
    }

    @Test
    void updateMovesMultipleStringKeysAndInvalidatesCachedRows() throws Exception {
        JdbcConfig config = itemsConfig("update_cached_keys");
        config.primaryKey = "name";
        config.primaryKeyIndex = 1;
        config.fieldSchemas = List.of(new FieldSchema("category", "INTEGER"), new FieldSchema("name", "VARCHAR"));
        config.maxCacheSize = 10;
        config.cacheTtl = 60;

        try (var connection = DriverManager.getConnection(config.url);
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE items (category INT, name VARCHAR PRIMARY KEY, extra VARCHAR)");
            statement.execute("INSERT INTO items VALUES (10,'Alice','keep'),(20,'Bob','also keep'),(30,'Carol',NULL)");
            CalciteSchema schema = CalciteSchema.createRootSchema(false);
            var table = new JdbcCalciteTable(config);
            schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", table);
            Set<Object> oldKeys = Set.of("Alice", "Bob", "Carol");
            table.getByPrimaryKey(oldKeys);
            assertEquals(oldKeys, table.getCachedByPrimaryKey(oldKeys).keySet());

            assertQuery(schema, "UPDATE items SET name = name || '-new', category = category + 1 WHERE category < 30",
                    List.of(2L));
            assertEquals(Set.of("Carol"), table.getCachedByPrimaryKey(oldKeys).keySet());
            assertQuery(schema, "SELECT name FROM items ORDER BY name", List.of("Alice-new", "Bob-new", "Carol"));
            assertQuery(schema, "SELECT category FROM items WHERE name IN ('Alice-new','Bob-new') ORDER BY name",
                    List.of(11, 21));
            assertQuery(schema, "UPDATE items SET name = 'unused' WHERE name = 'Alice'", List.of(0L));

            try (var rows = statement.executeQuery("SELECT extra FROM items WHERE name = 'Alice-new'")) {
                assertTrue(rows.next());
                assertEquals("keep", rows.getString(1));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(KeyType.class)
    void comparesJdbcPredicatesAndJoinsWithInMemorySql(KeyType keyType) throws Exception {
        JdbcConfig config = matrixConfig(keyType, false);
        try (var connection = DriverManager.getConnection(config.url); var statement = connection.createStatement()) {
            statement.execute("create table items (id " + keyType.name() + " primary key, label varchar, score int)");
            var schema = ConnectorSqlMatrix.schema(new JdbcCalciteTable(config));
            ConnectorSqlMatrix.seed(schema, keyType, false);
            if (keyType == KeyType.BIGINT) {
                ConnectorSqlMatrix.assertFilters(schema, false);
            }
            ConnectorSqlMatrix.assertJoins(schema, keyType, false);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksJdbcWriteVisibilityAndBatchRollbackWithAndWithoutCache(boolean cacheEnabled) throws Exception {
        JdbcConfig config = matrixConfig(KeyType.BIGINT, cacheEnabled);
        try (var connection = DriverManager.getConnection(config.url); var statement = connection.createStatement()) {
            statement.execute("create table items (id bigint primary key, label varchar, score int unique)");
            var table = new JdbcCalciteTable(config);
            var schema = ConnectorSqlMatrix.schema(table);
            ConnectorSqlMatrix.assertCachedWrites(schema, table, cacheEnabled);

            new SqlTestCase("""
                    INSERT INTO matrix_items VALUES (10, 'before failure', 100), (11, 'conflict', 20),
                                                   (12, 'after failure', 120)
                    """).setExpectedRootCause(new SQLException("Unique index or primary key violation"))
                    .setDebugOutput(false).test(schema);
            ConnectorSqlMatrix.check(schema, "SELECT id FROM matrix_items ORDER BY id", 2L);
            try (var rows = statement.executeQuery("SELECT id, label FROM items ORDER BY id")) {
                assertTrue(rows.next());
                assertEquals(2L, rows.getLong(1));
                assertEquals("occupied", rows.getString(2));
                assertFalse(rows.next());
            }
        }
    }

    private static JdbcConfig matrixConfig(KeyType keyType, boolean cacheEnabled) {
        JdbcConfig config = itemsConfig("sql_matrix");
        config.fieldSchemas = ConnectorSqlMatrix.fields(keyType);
        config.maxCacheSize = cacheEnabled ? 32 : 0;
        config.cacheTtl = cacheEnabled ? 60 : 0;
        return config;
    }

    private static JdbcConfig itemsConfig(String database) {
        JdbcConfig config = new JdbcConfig();
        config.url = "jdbc:h2:mem:" + database + "_" + UUID.randomUUID();
        config.tableName = "items";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("category", "INTEGER"));
        return config;
    }

    private static CalciteSchema itemsSchema(JdbcConfig config) {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", new JdbcCalciteTable(config));
        return schema;
    }

    private static void assertQuery(CalciteSchema schema, String sql, List<?> expected) throws Exception {
        assertEquals(expected, execute(schema, sql).stream().map(row -> row[0]).toList(), sql);
    }

    private static List<Object[]> execute(CalciteSchema schema, String sql) throws Exception {
        var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
        return bindable.bind(new ExecuteContextImpl(schema)).toList();
    }

    @AfterEach
    void closeDataSources() {
        JdbcDataSourceUtils.closeAll();
    }

    private static Connection openDatabase() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL";
        Connection connection = DriverManager.getConnection(url, "sa", "");
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100), age INT)");
            statement.execute("CREATE TABLE products (id INT PRIMARY KEY, name VARCHAR(100), price INT)");
            return connection;
        } catch (Exception failure) {
            connection.close();
            throw failure;
        }
    }

    private static void seedUsers(Connection connection, String values) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO users VALUES " + values);
        }
    }

    private static CalciteSchema jdbcSchema(Connection connection) throws Exception {
        String url = connection.getMetaData().getURL() + ";MODE=PostgreSQL";
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        var database = root.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("t1", jdbcTable(url, "users", "age"));
        database.add("qualified_users", jdbcTable(url, "PUBLIC.users", "age"));
        database.add("t2", jdbcTable(url, "products", "price"));
        database.add("t3", new InputTable());
        return root;
    }

    private static JdbcCalciteTable jdbcTable(String url, String tableName, String lastField) {
        JdbcConfig config = new JdbcConfig();
        config.url = url;
        config.username = "sa";
        config.password = "";
        config.driver = "org.h2.Driver";
        config.tableName = tableName;
        config.fieldSchemas = List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                new FieldSchema(lastField, "INTEGER"));
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.maxCacheSize = 100000;
        config.cacheTtl = 30;
        return new JdbcCalciteTable(config);
    }

    private static final class InputTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(new Object[][]{
                    {1, "Alice"},
                    {2, "Bob"},
                    {3, "Charlie"}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return typeFactory.builder()
                    .add("ID", SqlTypeName.INTEGER)
                    .add("NAME", SqlTypeName.VARCHAR, 20)
                    .build();
        }
    }
}
