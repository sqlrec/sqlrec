package com.sqlrec.connectors.jdbc;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.jdbc.calcite.JdbcCalciteTable;
import com.sqlrec.connectors.jdbc.config.JdbcConfig;
import com.sqlrec.connectors.jdbc.utils.JdbcDataSourceUtils;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.runtime.ExecuteContextImpl;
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
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcSqlTest {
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
            var metadata = new SqlFileSchemaAccess(List.of(CompileManager.parseSql(ddl)), List.of());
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
        return bindable.bind(schema, new ExecuteContextImpl(schema)).toList();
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
