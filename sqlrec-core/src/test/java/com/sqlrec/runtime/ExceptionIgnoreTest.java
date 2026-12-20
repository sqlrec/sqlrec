package com.sqlrec.runtime;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

public class ExceptionIgnoreTest {
    @AfterEach
    public void tearDown() {
        CalciteSchemaFactory.setGlobalSchema(null);
        JavaFunctionUtils.setSkipHmsQuery(false);
    }

    @Test
    @SilenceLoggers(ProxyAllBindable.class)
    public void testExceptionIgnore() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        CalciteSchemaFactory.setGlobalSchema(schema);

        JavaFunctionUtils.registerTableFunction("default", "test_fun", ExceptionIgnoreTest.TestFunction.class);
        JavaFunctionUtils.setSkipHmsQuery(true);

        List<String> sqlFun1 = Arrays.asList(
                "create sql function sql_fun1",
                "define input table input1(id int)",
                "cache table t2 as SELECT * FROM input1 where ID > 0",
                "cache table t3 as SELECT * FROM input1 where ID > 0",
                "cache table t4 as call test_fun(t3)",
                "cache table t5 as SELECT * from t2 union all SELECT * from t4",
                "return t5"
        );
        new CompileManager().compileSqlFunction("sql_fun1", sqlFun1);

        List<String> sqlFun2 = Arrays.asList(
                "create sql function sql_fun2",
                "define input table input1(id int)",
                "cache table t1 as call test_fun(input1)",
                "return t1"
        );
        new CompileManager().compileSqlFunction("sql_fun2", sqlFun2);

        List<String> sqlFun3 = Arrays.asList(
                "create sql function sql_fun3",
                "define input table input1(id int)",
                "cache table t1 as call test_fun(input1)",
                "return input1"
        );
        new CompileManager().compileSqlFunction("sql_fun3", sqlFun3);

        List<String> sqlFun4 = Arrays.asList(
                "create sql function sql_fun4",
                "define input table input1(id int)",
                "cache table t1 as call test_fun(input1)",
                "return select * from input1"
        );
        new CompileManager().compileSqlFunction("sql_fun4", sqlFun4);

        List<String> sqlFun5 = Arrays.asList(
                "create sql function sql_fun5",
                "define input table input1(id int)",
                "cache table t1 as call test_fun(input1)",
                "return select * from t1"
        );
        new CompileManager().compileSqlFunction("sql_fun5", sqlFun5);

        List<String> sqlFun6Child = Arrays.asList(
                "create sql function sql_fun6_child",
                "define input table input1(id int)",
                "return select * from input1"
        );
        new CompileManager().compileSqlFunction("sql_fun6_child", sqlFun6Child);

        List<String> sqlFun6 = Arrays.asList(
                "create sql function sql_fun6",
                "define input table input1(id int)",
                "cache table t1 as call test_fun(input1)",
                "return call sql_fun6_child(input1)"
        );
        new CompileManager().compileSqlFunction("sql_fun6", sqlFun6);

        List<String> sqlFun7 = Arrays.asList(
                "create sql function sql_fun7",
                "define input table input1(id int)",
                "set IGNORE_UNION_EXCEPTION=false",
                "cache table t1 as call test_fun(input1)",
                "cache table t2 as select * from input1 union all select * from t1",
                "return t2"
        );
        new CompileManager().compileSqlFunction("sql_fun7", sqlFun7);

        List<String> sqlFun8 = Arrays.asList(
                "create sql function sql_fun8",
                "define input table input1(id int)",
                "cache table healthy as select * from input1",
                "cache table failed as call test_fun(input1)",
                "cache table merged as call weighted_merge('', '1,1', 10, healthy, failed)",
                "return merged"
        );
        new CompileManager().compileSqlFunction("sql_fun8", sqlFun8);

        List<SqlTestCase> sqlList = Arrays.asList(
                new SqlTestCase(
                        "cache table t1 as select 1 as id",
                        Arrays.<Object[]>asList(
                                new Object[]{"t1", 1L}
                        )
                ),
                new SqlTestCase(
                        "cache table t3 as call sql_fun1(t1)",
                        Arrays.<Object[]>asList(
                                new Object[]{"t3", 1L}
                        )
                ),
                new SqlTestCase(
                        "cache table t4 as call sql_fun2(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t5 as call sql_fun3(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t6 as call sql_fun4(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t7 as call sql_fun5(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t8 as call sql_fun6(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t9 as call sql_fun7(t1)",
                        null,
                        new RuntimeException()
                ),
                new SqlTestCase(
                        "cache table t10 as call sql_fun8(t1)",
                        Arrays.<Object[]>asList(
                                new Object[]{"t10", 1L}
                        )
                )
        );

        for (SqlTestCase sqlTestCase : sqlList) {
            sqlTestCase.test(schema);
        }
    }

    public static class TestFunction {
        public CacheTable evaluate(CacheTable input) {
            if (input.scan(null).count() == 0) {
                return input;
            }
            throw new RuntimeException("mock exception");
        }
    }
}
