package com.sqlrec.connectors.filesystem;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.JsonColumnTypes;
import com.sqlrec.connectors.filesystem.calcite.FileSystemCalciteTable;
import com.sqlrec.connectors.filesystem.config.FileSystemConfig;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class FileSystemSqlTest {
    @TempDir
    static Path tempDir;

    private static Path csvFile;
    private static Path jsonFile;

    @BeforeAll
    static void initFiles() throws IOException {
        csvFile = tempDir.resolve("users.csv");
        Files.writeString(csvFile, "id,name,age\n1,Alice,30\n2,Bob,25\n3,Charlie,35");

        jsonFile = tempDir.resolve("products.json");
        Files.writeString(jsonFile, "[{\"id\": 1, \"name\": \"Book\", \"price\": 50}, {\"id\": 2, \"name\": \"Pen\", \"price\": 10}]");
    }

    @Test
    void groupsRowsFromAFilteredSubquery() throws Exception {
        CalciteSchema schema = csvSchema();
        new SqlTestCase("insert into t1 values (4, 'Dave', 30)", List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("""
                select age, count(*) as hits
                from (select age from t1 where age >= 30 and name <> 'Charlie') recent
                group by age having count(*) > 1
                """, List.<Object[]>of(new Object[]{30, 2L})).test(schema);
    }

    @Test
    void scansCsvAndFiltersByKeyAndNonKeyColumns() throws Exception {
        CalciteSchema schema = csvSchema();
        // scan from CSV
        new SqlTestCase("select * from t1",
                Arrays.asList(new Object[]{1, "Alice", 30}, new Object[]{2, "Bob", 25}, new Object[]{3, "Charlie", 35})).test(schema);

        // select with filter
        new SqlTestCase("select * from t1 where age > 25",
                Arrays.asList(new Object[]{1, "Alice", 30}, new Object[]{3, "Charlie", 35})).test(schema);

        // select with multiple filters
        new SqlTestCase("select * from t1 where id = 2 and name = 'Bob'",
                Collections.singletonList(new Object[]{2, "Bob", 25})).test(schema);
    }

    @Test
    void evaluatesPrimaryKeyExpressionsAndCorrelatedSubqueries() throws Exception {
        CalciteSchema schema = csvSchema();
        new SqlTestCase("select name from t1 where id = 1 + 1",
                Collections.singletonList(new Object[]{"Bob"})).test(schema);

        String subquery = "(select 1 from t1 where t1.id = t2.id and t1.age = 25)";
        new SqlTestCase("select name from t2 where exists " + subquery,
                Collections.singletonList(new Object[]{"Bob"})).test(schema);
        new SqlTestCase("select name from t2 where not exists " + subquery + " order by id",
                List.of(new Object[]{"Alice"}, new Object[]{"Charlie"})).test(schema);
    }

    @Test
    void changesCsvRowsInMemoryAndPreservesTheSourceFile() throws Exception {
        CalciteSchema schema = csvSchema();
        // The primary key is a lookup key, so another row with the same key is retained.
        new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice2', 31)",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1 order by name desc",
                Arrays.asList(new Object[]{1, "Alice2", 31}, new Object[]{1, "Alice", 30})).test(schema);

        // insert new row (memory only)
        new SqlTestCase("insert into t1 (id, name, age) values (4, 'Dave', 40)", null).test(schema);
        new SqlTestCase("select * from t1 where id = 4",
                Collections.singletonList(new Object[]{4, "Dave", 40})).test(schema);

        // delete
        new SqlTestCase("delete from t1 where id = 3", null).test(schema);
        new SqlTestCase("select * from t1 where id = 3",
                Collections.emptyList()).test(schema);

        // DELETE must remove only the selected row when another row shares its lookup key.
        new SqlTestCase("delete from t1 where id = 1 and name = 'Alice2'",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);

        // The updated value of one row can equal the old value of another row.
        new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice', 31)", null).test(schema);
        new SqlTestCase("update t1 set age = age + 1 where id = 1 and name = 'Alice'",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1 order by age",
                Arrays.asList(new Object[]{1, "Alice", 31}, new Object[]{1, "Alice", 32})).test(schema);
        assertEquals("id,name,age\n1,Alice,30\n2,Bob,25\n3,Charlie,35", Files.readString(csvFile));
    }

    @Test
    void joinsOnLookupKeyAndPreservesDuplicatesAndMissingMatches() throws Exception {
        CalciteSchema schema = csvSchema();

        new SqlTestCase("insert into t1 values (1, 'Alice2', 31)",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("delete from t1 where id = 3",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        // join with local table
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id order by t2.id, t1.name desc",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice2", 31},
                        new Object[]{1, "Alice", 1, "Alice", 30},
                        new Object[]{2, "Bob", 2, "Bob", 25}
                )).test(schema);

        // left join
        new SqlTestCase("select * from t2 left join t1 on t2.id = t1.id order by t2.id, t1.name desc",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice2", 31},
                        new Object[]{1, "Alice", 1, "Alice", 30},
                        new Object[]{2, "Bob", 2, "Bob", 25},
                        new Object[]{3, "Charlie", null, null, null}
                )).test(schema);

        // join with filter
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id where t1.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 31})).test(schema);

        // select with projection
        new SqlTestCase("select t1.id, t1.name from t2 join t1 on t2.id = t1.id order by t1.id, t1.name desc",
                Arrays.asList(new Object[]{1, "Alice2"}, new Object[]{1, "Alice"}, new Object[]{2, "Bob"})).test(schema);
    }

    @Test
    void joinsOnNonKeyColumnsAndPreservesNullInputs() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("users", getCsvUsersTable());
        new SqlTestCase("insert into users values (4, 'Dave', 30), (5, 'Eve', null)",
                Collections.singletonList(new Object[]{2L})).test(schema);

        String from = "select ages.age, users.id from (values (25), (30), (99), (cast(null as integer))) as ages(age) ";
        String orderBy = " order by ages.age nulls last, users.id";
        new SqlTestCase(from + "inner join users on users.age = ages.age" + orderBy,
                Arrays.asList(new Object[]{25, 2}, new Object[]{30, 1}, new Object[]{30, 4})).test(schema);
        new SqlTestCase(from + "left join users on ages.age = users.age" + orderBy,
                Arrays.asList(new Object[]{25, 2}, new Object[]{30, 1}, new Object[]{30, 4},
                        new Object[]{99, null}, new Object[]{null, null})).test(schema);
    }

    @Test
    void rejectsCompositeJoinAgainstFileTables() throws Exception {
        ConnectorSqlMatrix.assertCannotPlan(csvSchema(), """
                select a.id, t1.id from (values (1, 30), (2, 25)) as a(id, age)
                left join t1 on a.id = t1.id and a.age = t1.age
                """);
    }

    @Test
    void rejectsFileTableInANotInSubquery() throws Exception {
        ConnectorSqlMatrix.assertCannotPlan(csvSchema(), """
                select a.age from (values (25), (99), (cast(null as integer))) as a(age)
                where a.age not in (select age from t1)
                """);
    }

    @Test
    void scansFiltersAndModifiesJsonRows() throws Exception {
        Map<String, Table> tableMap = new HashMap<>();
        tableMap.put("t1", getJsonProductsTable());

        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return tableMap;
            }
        });

        // scan from JSON
        new SqlTestCase("select * from t1",
                Arrays.asList(new Object[]{1, "Book", 50}, new Object[]{2, "Pen", 10})).test(schema);

        // select with filter
        new SqlTestCase("select * from t1 where price > 20",
                Collections.singletonList(new Object[]{1, "Book", 50})).test(schema);

        // Another row with the same lookup key is retained.
        new SqlTestCase("insert into t1 (id, name, price) values (1, 'Book2', 60)", null).test(schema);
        new SqlTestCase("select * from t1 where id = 1 order by name desc",
                Arrays.asList(new Object[]{1, "Book2", 60}, new Object[]{1, "Book", 50})).test(schema);

        // insert new row
        new SqlTestCase("insert into t1 (id, name, price) values (3, 'Notebook', 30)", null).test(schema);
        new SqlTestCase("select * from t1 where id = 3",
                Collections.singletonList(new Object[]{3, "Notebook", 30})).test(schema);

        new SqlTestCase("update t1 set price = 55 where id = 1 and name = 'Book'",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1 order by name",
                Arrays.asList(new Object[]{1, "Book", 55}, new Object[]{1, "Book2", 60})).test(schema);

        // delete
        new SqlTestCase("delete from t1 where id = 2", null).test(schema);
        new SqlTestCase("select * from t1 where id = 2",
                Collections.emptyList()).test(schema);
    }

    @Test
    void treatsEmptyPathAsAnEmptyWritableTable() throws Exception {
        Map<String, Table> tableMap = new HashMap<>();
        tableMap.put("t1", getEmptyPathTable());

        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return tableMap;
            }
        });

        // scan empty table
        new SqlTestCase("select * from t1",
                Collections.emptyList()).test(schema);

        // insert into empty table
        new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice', 30)", null).test(schema);
        new SqlTestCase("select * from t1",
                Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);

        new SqlTestCase("insert into t1 (id, name, age) values (2, 'Bob', 25), (2, 'Carol', 26)",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t1 where id = 2 order by name",
                Arrays.asList(new Object[]{2, "Bob", 25}, new Object[]{2, "Carol", 26})).test(schema);
        new SqlTestCase("delete from t1 where id = 2",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t1 where id = 2", Collections.emptyList()).test(schema);
    }

    @Test
    void updatesOnlyMatchingRowsUnderSharedLookupKey() throws Exception {
        Map<String, Table> tableMap = new HashMap<>();
        tableMap.put("t1", getCsvUsersTable());
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return tableMap;
            }
        });

        new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice2', 31)", null).test(schema);
        new SqlTestCase("update t1 set name = 'Updated' where id = 1 and name = 'Alice'",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1 order by name",
                Arrays.asList(new Object[]{1, "Alice2", 31}, new Object[]{1, "Updated", 30})).test(schema);

        // Moving a row to a different lookup key must leave its sibling in place.
        new SqlTestCase("update t1 set id = 9 where id = 1 and name = 'Updated'",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice2", 31})).test(schema);
        new SqlTestCase("select * from t1 where id = 9",
                Collections.singletonList(new Object[]{9, "Updated", 30})).test(schema);
        new SqlTestCase("update t1 set age = 30 where id = 9",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 9",
                Collections.singletonList(new Object[]{9, "Updated", 30})).test(schema);
        new SqlTestCase("update t1 set name = 'Renamed', age = age + 2 where id = 9",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 9",
                Collections.singletonList(new Object[]{9, "Renamed", 32})).test(schema);
        new SqlTestCase("update t1 set id = 2 where id = 9",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 2 order by name",
                Arrays.asList(new Object[]{2, "Bob", 25}, new Object[]{2, "Renamed", 32})).test(schema);
        new SqlTestCase("select * from t1 where id = 9", Collections.emptyList()).test(schema);
        new SqlTestCase("update t1 set id = 2 where id = 9",
                Collections.singletonList(new Object[]{0L})).test(schema);
    }

    public static Table getCsvUsersTable() {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        fieldSchemas.add(new FieldSchema("id", "INTEGER"));
        fieldSchemas.add(new FieldSchema("name", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("age", "INTEGER"));

        FileSystemConfig config = new FileSystemConfig();
        config.path = csvFile.toString();
        config.format = "csv";
        config.fieldSchemas = fieldSchemas;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;

        return new FileSystemCalciteTable(config);
    }

    public static Table getJsonProductsTable() {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        fieldSchemas.add(new FieldSchema("id", "INTEGER"));
        fieldSchemas.add(new FieldSchema("name", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("price", "INTEGER"));

        FileSystemConfig config = new FileSystemConfig();
        config.path = jsonFile.toString();
        config.format = "json";
        config.fieldSchemas = fieldSchemas;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;

        return new FileSystemCalciteTable(config);
    }

    public static Table getEmptyPathTable() {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        fieldSchemas.add(new FieldSchema("id", "INTEGER"));
        fieldSchemas.add(new FieldSchema("name", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("age", "INTEGER"));

        FileSystemConfig config = new FileSystemConfig();
        config.path = null;
        config.format = "csv";
        config.fieldSchemas = fieldSchemas;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;

        return new FileSystemCalciteTable(config);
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

    @Test
    void adaptsJsonScalarArrayAndMapColumns(@TempDir Path directory) throws Exception {
        Path file = Files.writeString(directory.resolve("typed.json"), JsonColumnTypes.JSON);
        FileSystemConfig config = new FileSystemConfig();
        config.path = file.toString();
        config.format = "json";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = JsonColumnTypes.FIELDS;
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", new FileSystemCalciteTable(config));

        List<Object[]> expected = JsonColumnTypes.rows();
        new SqlTestCase("select * from items order by id", expected.reversed()).test(schema);
        new SqlTestCase("select * from items where id = " + JsonColumnTypes.LARGE_KEY, expected.subList(0, 1))
                .test(schema);
    }

    @Test
    void readsTypedJsonArraysThroughSqlScanAndPrimaryKeyLookup(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("arrays.json");
        Files.writeString(file, """
                [
                  {"id":1.0,"xs":[1.0,"2",null],"scores":[0.25,null],"matrix":[[0.5,null],null,[]],
                   "flags":[true,null],"tags":["red",7,{"x":1}]},
                  {"id":2e0,"xs":[3e0],"scores":[0.875],"matrix":[[0.75]],"flags":[false],"tags":[]},
                  {"id":3,"xs":[],"scores":[],"matrix":[],"flags":null,"tags":null},
                  {"id":4,"xs":null}
                ]
                """);
        FileSystemConfig config = new FileSystemConfig();
        config.path = file.toString();
        config.format = "json";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "BIGINT NOT NULL"),
                new FieldSchema("xs", "ARRAY<INTEGER>"), new FieldSchema("scores", "ARRAY<FLOAT>"),
                new FieldSchema("matrix", "ARRAY<ARRAY<DOUBLE>>"), new FieldSchema("flags", "ARRAY<BOOLEAN>"),
                new FieldSchema("tags", "ARRAY<VARCHAR>"));
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", new FileSystemCalciteTable(config));

        List<Object[]> sorted = query(schema,
                "select id, xs[1], cardinality(xs), scores[1], matrix[1][1], flags[1], tags[1] "
                        + "from items order by scores[1] desc nulls last, id");
        assertEquals(4, sorted.size());
        assertArrayEquals(new Object[]{2L, 3, 1, 0.875d, 0.75d, false, null}, sorted.get(0));
        assertArrayEquals(new Object[]{1L, 1, 3, 0.25d, 0.5d, true, "red"}, sorted.get(1));
        assertArrayEquals(new Object[]{3L, null, 0, null, null, null, null}, sorted.get(2));
        assertArrayEquals(new Object[]{4L, null, null, null, null, null, null}, sorted.get(3));

        List<Object[]> lookup = query(schema,
                "select xs[2], xs[3], scores[2], matrix[1][2], matrix[2], cardinality(matrix[3]), tags[3] "
                        + "from items where id = 1");
        assertEquals(1, lookup.size());
        assertArrayEquals(new Object[]{2, null, null, null, null, 0, "{\"x\":1}"}, lookup.get(0));
    }

    private static List<Object[]> query(CalciteSchema schema, String sql) throws Exception {
        var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
        return bindable.bind(new ExecuteContextImpl(schema)).toList();
    }

    private static CalciteSchema csvSchema() {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("t1", getCsvUsersTable());
        database.add("t2", new InputTable());
        return schema;
    }
}
