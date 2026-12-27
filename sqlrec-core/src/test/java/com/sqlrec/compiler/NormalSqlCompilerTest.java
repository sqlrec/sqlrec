package com.sqlrec.compiler;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.runtime.BindableInterface;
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
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class NormalSqlCompilerTest {
    @Test
    void stringLiteralsUseUnboundedVarcharAndExplicitCastsKeepTheirBounds() throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        var query = NormalSqlCompiler.getNormalSqlBindable(
                "SELECT '', 'a ', _UTF8'召回', CAST('a' AS CHAR(3)), CAST('b' AS VARCHAR(8))",
                schema, Consts.DEFAULT_SCHEMA_NAME);
        var fields = query.getReturnDataFields();
        assertUnboundedVarchar(fields.get(0).getType());
        assertUnboundedVarchar(fields.get(1).getType());
        assertUnboundedVarchar(fields.get(2).getType());
        assertEquals(StandardCharsets.UTF_8, fields.get(2).getType().getCharset());
        assertEquals(SqlTypeName.CHAR, fields.get(3).getType().getSqlTypeName());
        assertEquals(3, fields.get(3).getType().getPrecision());
        assertEquals(SqlTypeName.VARCHAR, fields.get(4).getType().getSqlTypeName());
        assertEquals(8, fields.get(4).getType().getPrecision());
        assertArrayEquals(new Object[]{"", "a ", "召回", "a  ", "b"},
                query.bind(new ExecuteContextImpl(schema)).toList().getFirst());
    }

    @Test
    void caseAndCoalescePreserveStringsFromValues() throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        var query = NormalSqlCompiler.getNormalSqlBindable("""
                SELECT src, CASE WHEN id = 1 THEN 'a' ELSE 'abcdef' END AS label,
                       COALESCE(CASE WHEN id = 1 THEN src END, 'fallback') AS resolved
                FROM (VALUES (1, 'b'), (2, 'long')) AS t(id, src)
                ORDER BY id
                """, schema, Consts.DEFAULT_SCHEMA_NAME);
        query.getReturnDataFields().forEach(field -> assertUnboundedVarchar(field.getType()));
        var rows = query.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{"b", "a", "b"}, rows.get(0));
        assertArrayEquals(new Object[]{"long", "abcdef", "fallback"}, rows.get(1));
    }

    @Test
    void stringColumnsAndLiteralsAreCompatible() throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("labels", CacheTable.fromRows("labels",
                List.of(new Object[]{"a"}, new Object[]{"skip"}, new Object[]{null}),
                List.of(DataTypeUtils.getRelDataTypeField("src", 0, "STRING"))));
        var query = NormalSqlCompiler.getNormalSqlBindable("""
                SELECT COALESCE(src, 'missing') AS label FROM labels
                WHERE src IN ('a', 'long') OR src IS NULL
                UNION ALL SELECT 'vector_recall'
                ORDER BY label
                """, schema, Consts.DEFAULT_SCHEMA_NAME);
        assertUnboundedVarchar(query.getReturnDataFields().getFirst().getType());
        assertEquals(List.of("a", "missing", "vector_recall"),
                query.bind(new ExecuteContextImpl(schema)).select(row -> row[0]).toList());
    }

    private static void assertUnboundedVarchar(RelDataType type) {
        assertEquals(SqlTypeName.VARCHAR, type.getSqlTypeName());
        assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, type.getPrecision());
    }

    @Test
    void renamingAllColumnsPreservesAliasesInResultRows() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("myTable", new MyTable());
        var expected = List.of(Map.of("user_id", 1, "label", "Alice"),
                Map.of("user_id", 2, "label", "Bob"), Map.of("user_id", 3, "label", "Charlie"));

        for (String suffix : List.of("", " ORDER BY ID")) {
            String sql = "SELECT ID AS user_id, NAME AS label FROM myTable" + suffix;
            var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
            var rows = bindable.bind(new ExecuteContextImpl(schema));

            assertEquals(expected, RowTransformUtils.convertToMapList(rows, bindable.getReturnDataFields()), sql);
        }
    }

    @Test
    void orderByUnselectedColumnDoesNotExposeTheSortKey() throws Exception {
        assertProjectedNames("SELECT NAME AS label FROM myTable ORDER BY ID DESC",
                List.of("Charlie", "Bob", "Alice"));
    }

    @Test
    void orderByExpressionPreservesLimitAndOffset() throws Exception {
        assertProjectedNames("SELECT NAME AS label FROM myTable ORDER BY CHAR_LENGTH(NAME) DESC, ID ASC LIMIT 1 OFFSET 1",
                List.of("Alice"));
    }

    @Test
    void orderByUnselectedAggregateDoesNotExposeTheAggregate() throws Exception {
        assertProjectedNames("SELECT NAME AS label FROM myTable GROUP BY NAME ORDER BY MAX(ID) DESC LIMIT 2",
                List.of("Charlie", "Bob"));
    }

    @Test
    void orderBySelectedColumnStillPreservesOrderAndAlias() throws Exception {
        assertProjectedNames("SELECT NAME AS label FROM myTable ORDER BY label DESC",
                List.of("Charlie", "Bob", "Alice"));
    }

    @Test
    void orderByPutsMissingScoresLastByDefault() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        String query = """
                SELECT item_id FROM (VALUES (1, CAST(NULL AS DOUBLE)),
                    (2, CAST(0.9 AS DOUBLE)), (3, CAST(0.4 AS DOUBLE))) AS candidates(item_id, score)
                ORDER BY score
                """;
        Map<String, List<Integer>> expectedOrders = Map.of(
                "ASC", List.of(3, 2, 1),
                "DESC", List.of(2, 3, 1),
                "DESC LIMIT 1", List.of(2),
                "DESC NULLS FIRST", List.of(1, 2, 3),
                "DESC NULLS LAST", List.of(2, 3, 1));

        for (var entry : expectedOrders.entrySet()) {
            String sql = query + entry.getKey();
            var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
            var itemIds = bindable.bind(new ExecuteContextImpl(schema)).select(row -> row[0]).toList();
            assertEquals(entry.getValue(), itemIds, sql);
        }
    }

    @Test
    void windowSortDefaultsToNullsLastAndHonorsExplicitOrdering() throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        String query = """
                SELECT RANK() OVER %s AS r
                FROM (VALUES (1, CAST(NULL AS DOUBLE)), (2, CAST(0.9 AS DOUBLE)),
                    (3, CAST(0.4 AS DOUBLE))) AS candidates(id, score)
                %s
                ORDER BY id
                """;
        var expected = Map.of(
                "ASC", List.of(3L, 2L, 1L),
                "DESC", List.of(3L, 1L, 2L),
                "DESC NULLS LAST", List.of(3L, 1L, 2L),
                "DESC NULLS FIRST", List.of(1L, 2L, 3L));
        for (var entry : expected.entrySet()) {
            String window = "(ORDER BY score " + entry.getKey() + ")";
            for (String sql : List.of(query.formatted(window, ""), query.formatted("w", "WINDOW w AS " + window))) {
                var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
                var ranks = bindable.bind(new ExecuteContextImpl(schema)).select(row -> row[0]).toList();
                assertEquals(entry.getValue(), ranks, sql);
            }
        }
    }

    @Test
    void sortedJoinKeepsUniqueColumnNamesWhenCached() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("myTable", new MyTable());
        new SqlTestCase("CACHE TABLE sorted_join AS SELECT l.ID AS ID, r.ID AS id "
                + "FROM myTable l JOIN myTable r ON l.ID = r.ID ORDER BY l.NAME", null).test(schema);

        BindableInterface bindable = NormalSqlCompiler.getNormalSqlBindable(
                "SELECT * FROM sorted_join ORDER BY ID", schema, Consts.DEFAULT_SCHEMA_NAME);
        assertEquals(List.of("ID", "id0"),
                bindable.getReturnDataFields().stream().map(field -> field.getName()).toList());
        List<Object[]> rows = bindable.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(3, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            assertArrayEquals(new Object[]{i + 1, i + 1}, rows.get(i));
        }
    }

    private void assertProjectedNames(String sql, List<String> expected) throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("myTable", new MyTable());
        BindableInterface bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);

        assertEquals(List.of("label"), bindable.getReturnDataFields().stream().map(field -> field.getName()).toList());
        List<Object[]> rows = bindable.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(expected.size(), rows.size());
        for (int i = 0; i < rows.size(); i++) {
            assertArrayEquals(new Object[]{expected.get(i)}, rows.get(i));
        }
    }

    @Test
    public void testNormalSqlCompiler() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.singletonMap("myTable", new MyTable());
            }
        });

        List<SqlTestCase> sqlList = Arrays.asList(
                new SqlTestCase(
                        "select * from myTable",
                        Arrays.asList(
                                new Object[]{1, "Alice"},
                                new Object[]{2, "Bob"},
                                new Object[]{3, "Charlie"}
                        )
                ),
                new SqlTestCase(
                        "SELECT NAME, count(*) as cnt FROM myTable where ID > 1 group by NAME",
                        Arrays.asList(
                                new Object[]{"Bob", 1L},
                                new Object[]{"Charlie", 1L}
                        )
                ),
                new SqlTestCase(
                        "cache table t0 as select 1 as a",
                        Arrays.<Object[]>asList(
                                new Object[]{"t0", 1L}
                        )
                ),
                new SqlTestCase(
                        "select * from t0",
                        Arrays.<Object[]>asList(
                                new Object[]{1}
                        )
                ),
                new SqlTestCase(
                        "cache table t1 as SELECT * FROM myTable",
                        Arrays.<Object[]>asList(
                                new Object[]{"t1", 3L}
                        )
                ),
                new SqlTestCase(
                        "select * from t1",
                        Arrays.asList(
                                new Object[]{1, "Alice"},
                                new Object[]{2, "Bob"},
                                new Object[]{3, "Charlie"}
                        )
                ),
                new SqlTestCase(
                        "cache table t2 as SELECT NAME, count(*) as cnt FROM myTable where ID > 1 group by NAME",
                        Arrays.<Object[]>asList(
                                new Object[]{"t2", 2L}
                        )
                ),
                new SqlTestCase(
                        "select * from t2",
                        Arrays.asList(
                                new Object[]{"Bob", 1L},
                                new Object[]{"Charlie", 1L}
                        )
                )
        );

        for (SqlTestCase sqlTestCase : sqlList) {
            sqlTestCase.test(schema);
        }
    }

    @Test
    public void testPlanValidationWithExpectedStrings() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.singletonMap("myTable", new MyTable());
            }
        });

        String expectedLogicalPlan = """
                LogicalProject(ID=[$0], NAME=[$1])
                  LogicalTableScan(table=[[default, myTable]])""";
        String expectedPhysicalPlan = """
                EnumerableTableScan(table=[[default, myTable]])""";
        String expectedJavaExpression = """
                public org.apache.calcite.linq4j.Enumerable bind(final org.apache.calcite.DataContext root) {
                  return org.apache.calcite.schema.Schemas.enumerable((org.apache.calcite.schema.ScannableTable) root.getRootSchema().getSubSchema("default").getTable("myTable"), root);
                }


                public Class getElementType() {
                  return java.lang.Object[].class;
                }""";

        List<Object[]> expectedResults = new ArrayList<>();
        expectedResults.add(new Object[]{1, "Alice"});
        expectedResults.add(new Object[]{2, "Bob"});
        expectedResults.add(new Object[]{3, "Charlie"});

        SqlTestCase planValidationCase = new SqlTestCase(
                "select * from myTable",
                expectedResults,
                expectedLogicalPlan,
                expectedPhysicalPlan,
                expectedJavaExpression
        );
        planValidationCase.test(schema);
    }

    public static class MyTable extends SqlRecTable implements ScannableTable {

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
