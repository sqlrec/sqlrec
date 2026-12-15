package com.sqlrec.compiler;

import com.sqlrec.common.config.Consts;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.sql.SqlNode;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
public class SqlFunctionCompileIntegrationTest {
    @Test
    public void testSqlCompile() throws Exception {
        List<String> fun1SqlList = Arrays.asList(
                "create sql function fun1",
                "return"
        );
        new CompileManager().compileSqlFunction("fun1", fun1SqlList);

        List<String> fun2SqlList = Arrays.asList(
                "create sql function fun2",
                "call fun1()",
                "return"
        );
        new CompileManager().compileSqlFunction("fun2", fun2SqlList);

        List<String> recursiveSql = Arrays.asList(
                "create sql function fun1",
                "call fun2()",
                "return"
        );
        Exception failure = assertThrows(Exception.class,
                () -> new CompileManager().compileSqlFunction("fun1", recursiveSql));
        assertTrue(failure.getMessage().contains("circular dependency: fun2->fun1"), failure::toString);
    }

    @Test
    public void testSqlCompileInDb() throws Exception {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String first = "test_compile1_" + suffix;
        String second = "test_compile2_" + suffix;
        try {
            db.insertSqlFunction(SqlFunction.create(first, List.of(
                    "create sql function " + first, "call " + second + "()", "return")));
            db.insertSqlFunction(SqlFunction.create(second, List.of(
                    "create sql function " + second, "call " + first + "()", "return")));
            Exception failure = assertThrows(Exception.class, () -> new CompileManager().getSqlFunction(first));
            assertTrue(failure.getMessage().contains("circular dependency: " + first + " trace: " + first + "->" + second),
                    failure::toString);
        } finally {
            db.deleteSqlFunction(first);
            db.deleteSqlFunction(second);
        }
    }

    @Test
    public void testSqlCompileInRuntime() throws Exception {
        List<String> fun1SqlList = Arrays.asList(
                "create sql function fun1",
                "cache table t1 as select 1 as id",
                "call get('func_name')() like t1",
                "return t1"
        );
        new CompileManager().compileSqlFunction("fun1", fun1SqlList);

        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        ExecuteContextImpl executeContext = new ExecuteContextImpl(schema);
        executeContext.setVariable("func_name", "fun1");
        SqlNode flinkSqlNode = SqlRecSqlParser.parse("call fun1()");
        BindableInterface bindable = new CompileManager().compileSql(
                flinkSqlNode, schema, Consts.DEFAULT_SCHEMA_NAME, "call fun1()"
        );

        Exception failure = assertThrows(Exception.class, () -> bindable.bind(schema, executeContext));
        assertTrue(ExceptionUtils.getRootCauseMessage(failure)
                        .contains("Circular dependency detected: fun1 in stack: fun1"),
                () -> ExceptionUtils.getStackTrace(failure));
    }
}
