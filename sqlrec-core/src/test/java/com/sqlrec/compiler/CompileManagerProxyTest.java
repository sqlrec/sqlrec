package com.sqlrec.compiler;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.CacheTableBindable;
import com.sqlrec.runtime.IfBindable;
import com.sqlrec.runtime.ProxyAllBindable;
import com.sqlrec.runtime.ReturnBindable;
import com.sqlrec.runtime.SetBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.sql.SqlNode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CompileManagerProxyTest {

    private static ProxyAllBindable compile(String sql) throws Exception {
        var statement = new CompileManager().compileSql(SqlRecSqlParser.parse(sql),
                CalciteSchema.createRootSchema(false), Consts.DEFAULT_SCHEMA_NAME, sql);
        return assertInstanceOf(ProxyAllBindable.class, statement);
    }

    @Test
    void exhaustiveIfStillNeedsAnEmptyReturnToFinishTheFunction() throws Exception {
        var compiler = new FunctionCompiler(CalciteSchema.createRootSchema(false), new CompileManager());
        compiler.compile("CREATE SQL FUNCTION choose_value");
        compiler.compile("IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)");
        assertFalse(compiler.isComplete());

        compiler.compile("RETURN");
        assertTrue(compiler.isComplete());
        assertEquals(1, compiler.getFunctionBindable().getReturnDataFields().size());
    }

    @Test
    void compileSqlReturnsAProxyAroundTheRawBindable() throws Exception {
        String sql = "set proxy_key=proxy_value";
        SqlNode sqlNode = SqlRecSqlParser.parse(sql);

        ProxyAllBindable proxy = compile(sql);
        assertInstanceOf(SetBindable.class, proxy.getDelegate());
        assertFalse(proxy.getDelegate() instanceof ProxyAllBindable);
        assertEquals(sql, proxy.getSql());
        assertEquals("set", proxy.getName());
    }

    @Test
    void compileSqlKeepsIfBranchesRawForConcreteTypeValidation() throws Exception {
        String sql = "IF (SELECT true) "
                + "THEN (cache table proxy_result as SELECT 1 as id) "
                + "ELSE (cache table proxy_result as SELECT 2 as id)";
        SqlNode sqlNode = SqlRecSqlParser.parse(sql);

        ProxyAllBindable proxy = compile(sql);
        IfBindable ifBindable = assertInstanceOf(IfBindable.class, proxy.getDelegate());
        assertInstanceOf(CacheTableBindable.class, ifBindable.getThenClause());
        assertInstanceOf(CacheTableBindable.class, ifBindable.getElseClause());
        assertFalse(ifBindable.getThenClause() instanceof ProxyAllBindable);
        assertFalse(ifBindable.getElseClause() instanceof ProxyAllBindable);
        assertEquals("proxy_result", proxy.getName());
    }

    @Test
    void functionBodyContainsExactlyOneProxyPerCompiledStatement() throws Exception {
        FunctionCompiler compiler = new FunctionCompiler(
                CalciteSchema.createRootSchema(false),
                new CompileManager()
        );
        compiler.compileAllSql(List.of(
                "create sql function proxy_test",
                "set proxy_key=proxy_value",
                "return"
        ));
        SqlFunctionBindable function = compiler.getFunctionBindable();

        assertEquals(2, function.getBindableList().size());
        ProxyAllBindable statement = assertInstanceOf(
                ProxyAllBindable.class,
                function.getBindableList().get(0)
        );
        assertInstanceOf(SetBindable.class, statement.getDelegate());
        assertFalse(statement.getDelegate() instanceof ProxyAllBindable);
        assertEquals("proxy_test:set:1", statement.getName());

        BindableInterface executableFunction = ProxyAllBindable.wrap(function);
        ProxyAllBindable functionProxy = assertInstanceOf(ProxyAllBindable.class, executableFunction);
        assertSame(function, functionProxy.getDelegate());
        assertEquals("proxy_test", executableFunction.getName());
    }

    @Test
    void functionLabelsNumberStatementsAndRepeatedCacheWrites() throws Exception {
        var compiler = new FunctionCompiler(CalciteSchema.createRootSchema(false), new CompileManager());
        compiler.compileAllSql(List.of(
                "CREATE SQL FUNCTION ranking",
                "CACHE TABLE items AS SELECT 1 AS id",
                "/* tune */ SET proxy_key=proxy_value",
                "IF (SELECT TRUE) THEN (CACHE TABLE items AS SELECT 2 AS id)",
                "RETURN items"
        ));

        assertEquals(List.of("ranking:items", "ranking:set:2", "ranking:items:3", "ranking:RETURN"),
                compiler.getFunctionBindable().getBindableList().stream().map(BindableInterface::getName).toList());
    }

    @Test
    void compileReturnProducesAProxyThatPreservesReturnSemantics() throws Exception {
        String sql = "RETURN SELECT 1 AS id";
        ProxyAllBindable proxy = compile(sql);
        assertInstanceOf(ReturnBindable.class, proxy.getDelegate());
        assertTrue(proxy.containsReturn());
        assertEquals("return", proxy.getName());
    }
}
