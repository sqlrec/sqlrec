package com.sqlrec.node;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.utils.SchemaUtils;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UnionTest {
    @Test
    public void usesSqlrecUnionForAllAndDistinct() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);

        BindableInterface unionAll = NormalSqlCompiler.getNormalSqlBindable(
                "select 1 as id union all select 2 as id",
                schema,
                Consts.DEFAULT_SCHEMA_NAME);
        assertTrue(unionAll.getPhysicalPlan().contains("SqlrecEnumerableUnion"));
        assertTrue(unionAll.getJavaExpression().contains("snakeMerge("));

        BindableInterface unionDistinct = NormalSqlCompiler.getNormalSqlBindable(
                "select 1 as id union select 1 as id",
                schema,
                Consts.DEFAULT_SCHEMA_NAME);
        assertTrue(unionDistinct.getPhysicalPlan().contains("SqlrecEnumerableUnion"));
        assertTrue(unionDistinct.getJavaExpression().contains("snakeMergeDistinct("));
    }

    @Test
    public void comparesMixedIntegerTypesByValue() throws Exception {
        CalciteSchema schema = mixedIdSchema();

        new SqlTestCase("select id from int_ids union select id from big_ids order by id",
                List.of(new Object[]{1L}, new Object[]{2L}, new Object[]{3_000_000_000L})).test(schema);
        new SqlTestCase("select id from int_ids except select id from big_ids",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("select id from big_ids except select id from int_ids",
                List.<Object[]>of(new Object[]{3_000_000_000L})).test(schema);
        new SqlTestCase("select id from int_ids intersect select id from big_ids",
                List.<Object[]>of(new Object[]{2L})).test(schema);
        new SqlTestCase("select id from big_ids intersect select id from int_ids",
                List.<Object[]>of(new Object[]{2L})).test(schema);
    }

    @Test
    public void unionAllWidensValuesBeforeAggregationSortingAndArithmetic() throws Exception {
        CalciteSchema schema = mixedIdSchema();
        String union = "select id from int_ids union all select id from big_ids";

        new SqlTestCase("select sum(id) from (" + union + ") t",
                List.<Object[]>of(new Object[]{3_000_000_005L})).test(schema);
        new SqlTestCase("select id, id + 1 from (" + union + ") t order by id",
                List.of(new Object[]{1L, 2L}, new Object[]{2L, 3L}, new Object[]{2L, 3L},
                        new Object[]{3_000_000_000L, 3_000_000_001L})).test(schema);

        // The wider input can also come first. Keep SQLRec's interleaved merge order.
        new SqlTestCase("select id from big_ids union all select id from int_ids",
                List.of(new Object[]{2L}, new Object[]{1L}, new Object[]{3_000_000_000L},
                        new Object[]{2L})).test(schema);
    }

    @Test
    public void unionWidensFloatingPointTypes() throws Exception {
        new SqlTestCase("""
                select 1 as a, cast(3000000000 as bigint) as b, cast(1.5 as float) as c
                union all
                select cast(2.5 as double), cast(3.5 as double), cast(4.5 as double)
                """, List.of(new Object[]{1.0, 3_000_000_000.0, 1.5},
                new Object[]{2.5, 3.5, 4.5})).test(CalciteSchema.createRootSchema(false));
    }

    @Test
    public void unionHandlesEmptyInputs() throws Exception {
        CalciteSchema schema = mixedIdSchema();
        schema.add("empty_ids", CacheTable.fromRows("empty_ids", List.of(),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"))));
        // The empty BIGINT branch still determines the type of the non-empty INTEGER branch.
        var expected = List.of(new Object[]{1L}, new Object[]{2L});
        new SqlTestCase("select id from empty_ids union all select id from int_ids", expected).test(schema);
        new SqlTestCase("select id from int_ids union select id from empty_ids order by id", expected).test(schema);
    }

    @Test
    public void unionConvertsNestedValuesBeforeDeduplicationAndLookup() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        new SqlTestCase("""
                select array[1] as ids
                union select array[cast(1 as bigint)]
                """, List.<Object[]>of(new Object[]{List.of(1L)})).test(schema);
        new SqlTestCase("""
                select ids[1] + 1, m[cast(1 as bigint)] + 1 from (
                    select array[1] as ids, map[1, 10] as m
                    union all
                    select array[cast(2 as bigint)], map[cast(1 as bigint), cast(20 as bigint)]
                ) t
                """, List.of(new Object[]{2L, 11L}, new Object[]{3L, 21L})).test(schema);
    }

    @Test
    public void unionConvertsNestedCollectionsWithoutMutatingSourceTables() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        Object[] sourceRow = {1, nestedItems(1, 2, 10)};
        schema.add("narrow_rows", CacheTable.fromRows("narrow_rows",
                List.of(sourceRow, new Object[]{2, null}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "INTEGER"),
                        DataTypeUtils.getRelDataTypeField("items", 1, "MAP<INTEGER, ARRAY<INTEGER>>"))));

        schema.add("wide_rows", CacheTable.fromRows("wide_rows",
                List.of(new Object[]{1L, nestedItems(1L, 2L, 10L)}, new Object[]{2L, null}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"),
                        DataTypeUtils.getRelDataTypeField("items", 1, "MAP<BIGINT, ARRAY<BIGINT>>"))));

        new SqlTestCase("select * from narrow_rows union select * from wide_rows order by id",
                List.of(new Object[]{1L, nestedItems(1L, 2L, 10L)}, new Object[]{2L, null})).test(schema);
        assertArrayEquals(new Object[]{1, nestedItems(1, 2, 10)}, sourceRow);
    }

    private static <T> Map<T, List<T>> nestedItems(T key, T keyWithNullValue, T value) {
        Map<T, List<T>> items = new LinkedHashMap<>();
        items.put(key, Arrays.asList(value, null));
        items.put(keyWithNullValue, null);
        return items;
    }

    @Test
    public void unionAllInterleavesAllBranchesWhenTypesDiffer() throws Exception {
        String sql = """
                select id, 'a' as src from int_ids
                union all select id, 'bb' from big_ids
                union all select id, 'ccc' from int_ids
                union all select id, 'dddd' from big_ids
                """;
        var expected = List.of(new Object[]{1L, "a"}, new Object[]{2L, "bb"},
                new Object[]{1L, "ccc"}, new Object[]{2L, "dddd"},
                new Object[]{2L, "a"}, new Object[]{3_000_000_000L, "bb"},
                new Object[]{2L, "ccc"}, new Object[]{3_000_000_000L, "dddd"});
        var schema = mixedIdSchema();
        new SqlTestCase(sql, expected).test(schema);
        new SqlTestCase(sql + "LIMIT 4", expected.subList(0, 4)).test(schema);
    }

    @Test
    public void listaggPreservesMultipleRecallReasons() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        List<String> labels = List.of(
                "itemcf_recall", "global_hot_recall", "user_genre_interest_recall", "vector_recall");
        for (int i = 0; i < labels.size(); i++) {
            new SqlTestCase("cache table branch%d as select 1 as movie_id, '%s' as rec_reason"
                    .formatted(i, labels.get(i))).test(schema);
        }
        new SqlTestCase("""
                cache table merged as
                select * from branch0 union all select * from branch1
                union all select * from branch2 union all select * from branch3
                union all select * from branch3
                """).test(schema);
        var merged = SchemaUtils.getCacheTable("merged", schema);
        assertEquals(5, merged.getKnownRowCount());
        assertUnboundedVarchar(merged.getDataFields().get(1).getType());

        var aggregate = NormalSqlCompiler.getNormalSqlBindable("""
                select listagg(distinct rec_reason) as rec_reason
                from merged group by movie_id
                """, schema, Consts.DEFAULT_SCHEMA_NAME);
        assertUnboundedVarchar(aggregate.getReturnDataFields().getFirst().getType());
        var rows = aggregate.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(1, rows.size());
        // LISTAGG has no ordering clause. Compare all labels without trimming or removing duplicates.
        String reasons = (String) rows.getFirst()[0];
        assertEquals(labels.stream().sorted().toList(), Arrays.stream(reasons.split(",", -1)).sorted().toList());
    }

    @Test
    public void unionPreservesExistingSpacesAndWidensNumbersIndependently() throws Exception {
        new SqlTestCase("""
                select id, 'a ' as src from int_ids
                union select id, 'long' from big_ids
                order by id, src
                """, List.of(new Object[]{1L, "a "}, new Object[]{2L, "a "},
                new Object[]{2L, "long"}, new Object[]{3_000_000_000L, "long"})).test(mixedIdSchema());
    }

    @Test
    public void setOperationsDistinguishIntentionalTrailingSpaces() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        new SqlTestCase("select 'a' as src except select 'a '", List.<Object[]>of(new Object[]{"a"})).test(schema);
        new SqlTestCase("select 'a ' as src intersect select 'a'", List.of()).test(schema);
        new SqlTestCase("select 'a' as src union select 'a '",
                List.of(new Object[]{"a"}, new Object[]{"a "})).test(schema);
    }

    private static void assertUnboundedVarchar(RelDataType type) {
        assertEquals(SqlTypeName.VARCHAR, type.getSqlTypeName());
        assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, type.getPrecision());
    }

    @Test
    public void unionAllKeepsEqualWidthLiteralsVaryingAndExplicitCharFixed() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        String sql = """
                select 'abc' as src, cast('a' as char(3)) as fixed_src
                union all select 'def', cast('abc' as char(3))
                """;
        var result = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
        assertUnboundedVarchar(result.getReturnDataFields().get(0).getType());
        var fixed = result.getReturnDataFields().get(1).getType();
        assertEquals(SqlTypeName.CHAR, fixed.getSqlTypeName());
        assertEquals(3, fixed.getPrecision());
        var rows = result.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{"abc", "a  "}, rows.get(0));
        assertArrayEquals(new Object[]{"def", "abc"}, rows.get(1));
    }

    @Test
    public void unionPreservesVaryingStringsFromCaseAndValues() throws Exception {
        new SqlTestCase("""
                select case when id = 1 then 'a' else 'abc' end as src from int_ids
                union all select src from (values ('b'), ('long')) as t(src)
                order by src
                """, List.of(new Object[]{"a"}, new Object[]{"abc"}, new Object[]{"b"}, new Object[]{"long"}))
                .test(mixedIdSchema());
    }

    @Test
    public void widensOnlyMismatchedColumnsAcrossMultipleBranches() throws Exception {
        new SqlTestCase("""
                select id, 'a' as src from int_ids
                union select cast(null as integer), 'b'
                union select id, 'a' from big_ids
                order by id nulls last
                """, List.of(new Object[]{1L, "a"}, new Object[]{2L, "a"},
                new Object[]{3_000_000_000L, "a"}, new Object[]{null, "b"})).test(mixedIdSchema());
    }

    private static CalciteSchema mixedIdSchema() {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("int_ids", CacheTable.fromRows("int_ids",
                List.of(new Object[]{1}, new Object[]{2}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "INTEGER"))));
        schema.add("big_ids", CacheTable.fromRows("big_ids",
                List.of(new Object[]{2L}, new Object[]{3_000_000_000L}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"))));
        return schema;
    }

    @Test
    public void testUnionSql() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);

        List<SqlTestCase> sqlList = Arrays.asList(
                new SqlTestCase(
                        "cache table t0 as select 1 as a union all select 2 as a union all select 3 as a",
                        Arrays.<Object[]>asList(
                                new Object[]{"t0", 3L}
                        )
                ),
                new SqlTestCase(
                        "cache table t1 as select 4 as a union all select 5 as a union all select 6 as a",
                        Arrays.<Object[]>asList(
                                new Object[]{"t1", 3L}
                        )
                ),
                new SqlTestCase(
                        "cache table t2 as select 7 as a union all select 8 as a union all select 9 as a",
                        Arrays.<Object[]>asList(
                                new Object[]{"t2", 3L}
                        )
                ),
                new SqlTestCase(
                        "cache table distinct_union as select 1 as a union select 1 as a",
                        Arrays.<Object[]>asList(
                                new Object[]{"distinct_union", 1L}
                        )
                ),
                new SqlTestCase(
                        "cache table distinct_row_union as "
                                + "select 1 as a, 'same' as b union select 1 as a, 'same' as b",
                        Arrays.<Object[]>asList(
                                new Object[]{"distinct_row_union", 1L}
                        )
                ),
                new SqlTestCase(
                        "select * from t0 union all select * from t1 union all select * from t2",
                        Arrays.asList(
                                new Object[]{1},
                                new Object[]{4},
                                new Object[]{7},
                                new Object[]{2},
                                new Object[]{5},
                                new Object[]{8},
                                new Object[]{3},
                                new Object[]{6},
                                new Object[]{9}
                        )
                ),
                new SqlTestCase(
                        "select * from t0 union select * from t1 union select * from t2",
                        Arrays.asList(
                                new Object[]{1},
                                new Object[]{4},
                                new Object[]{7},
                                new Object[]{2},
                                new Object[]{5},
                                new Object[]{8},
                                new Object[]{3},
                                new Object[]{6},
                                new Object[]{9}
                        )
                )
        );

        for (SqlTestCase sqlTestCase : sqlList) {
            sqlTestCase.test(schema);
        }
    }
}
