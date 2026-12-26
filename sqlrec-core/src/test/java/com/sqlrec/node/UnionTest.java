package com.sqlrec.node;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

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
