package com.sqlrec.runtime;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.utils.SqlTestCase;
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

import java.util.Collections;
import java.util.Map;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AssertBindableTest {
    @Test
    void sqlFailureReportsTheAssertionAlias() throws Exception {
        CalciteSchema schema = buildSchema();
        String sql = "ASSERT SELECT TRUE AS valid, FALSE AS has_candidates";
        BindableInterface plan = new CompileManager().compileSql(
                SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> plan.bind(schema, new ExecuteContextImpl(schema)));
        Throwable cause = error;
        while (cause.getCause() != null) cause = cause.getCause();
        assertTrue(cause.getMessage().toLowerCase(Locale.ROOT).contains("has_candidates"));
        assertTrue(cause.getMessage().contains("index 1"));
    }

    @Test
    void allRuntimeAssertionFailuresIncludeColumnNames() {
        CalciteSchema schema = buildSchema();
        ExecuteContextImpl context = new ExecuteContextImpl(schema);
        for (Object value : new Object[]{false, null, "invalid"}) {
            BindableInterface source = mock(BindableInterface.class);
            when(source.getReturnDataFields()).thenReturn(List.of(
                    DataTypeUtils.getRelDataTypeField("expected_boolean", 0, SqlTypeName.BOOLEAN)));
            when(source.bind(schema, context)).thenReturn(Linq4j.singletonEnumerable(new Object[]{value}));
            AssertBindable assertion = new AssertBindable(source);
            RuntimeException error = assertThrows(RuntimeException.class, () -> assertion.bind(schema, context));
            assertTrue(error.getMessage().contains("column 'expected_boolean'"));
            assertTrue(error.getMessage().contains("index 0"));
        }
    }

    @Test
    void allTrueRowsMustStillMatchTheDeclaredColumnCount() {
        CalciteSchema schema = buildSchema();
        ExecuteContextImpl context = new ExecuteContextImpl(schema);
        BindableInterface source = mock(BindableInterface.class);
        when(source.getReturnDataFields()).thenReturn(List.of(
                DataTypeUtils.getRelDataTypeField("expected_boolean", 0, SqlTypeName.BOOLEAN)));
        AssertBindable assertion = new AssertBindable(source);

        for (Object[] row : List.of(new Object[0], new Object[]{true, true})) {
            when(source.bind(schema, context)).thenReturn(Linq4j.singletonEnumerable(row));
            RuntimeException error = assertThrows(RuntimeException.class, () -> assertion.bind(schema, context));
            assertTrue(error.getMessage().contains("columns, expected 1"));
        }
    }


    @Test
    public void testAssertPassTrue() throws Exception {
        CalciteSchema schema = buildSchema();

        // single boolean true -> assertion passes, no result returned
        SqlTestCase passCase = new SqlTestCase(
                "assert select count(*) > 0 from myTable", null);
        passCase.test(schema);

        // multiple boolean columns, all true -> passes
        SqlTestCase multiColCase = new SqlTestCase(
                "assert select count(*) > 0, count(*) >= 3 from myTable", null);
        multiColCase.test(schema);
    }

    @Test
    public void testAssertPassWithWhere() throws Exception {
        CalciteSchema schema = buildSchema();

        SqlTestCase passCase = new SqlTestCase(
                "assert select count(*) > 0 from myTable where id > 1", null);
        passCase.test(schema);
    }

    @Test
    public void testAssertFailWhenFalse() throws Exception {
        CalciteSchema schema = buildSchema();

        // myTable has 3 rows; count(*) > 100 is false -> assert throws
        SqlTestCase failCase = new SqlTestCase(
                "assert select count(*) > 100 from myTable",
                null,
                new RuntimeException("returned false"));
        failCase.test(schema);
    }

    @Test
    public void testAssertFailWhenNoRows() throws Exception {
        CalciteSchema schema = buildSchema();

        // WHERE filters out all rows -> empty result -> assert throws "no rows"
        SqlTestCase failCase = new SqlTestCase(
                "assert select true from myTable where id > 1000",
                null,
                new RuntimeException("no rows"));
        failCase.test(schema);
    }

    @Test
    public void testAssertFailWhenNullBoolean() throws Exception {
        CalciteSchema schema = buildSchema();

        // Return a BOOLEAN NULL rather than a false aggregate expression.
        SqlTestCase failCase = new SqlTestCase(
                "assert select cast(null as boolean) from myTable",
                null,
                new RuntimeException("returned null"));
        failCase.test(schema);
    }

    @Test
    public void testAssertBindableNotParallelizable() throws Exception {
        CalciteSchema schema = buildSchema();

        com.sqlrec.compiler.CompileManager cm = new com.sqlrec.compiler.CompileManager();
        org.apache.calcite.sql.SqlNode node =
                SqlRecSqlParser.parse(
                        "assert select count(*) > 0 from myTable");
        BindableInterface bindable = cm.compileSql(
                node, schema, Consts.DEFAULT_SCHEMA_NAME,
                "assert select count(*) > 0 from myTable");

        assertInstanceOf(ProxyAllBindable.class, bindable);
        BindableInterface delegate = ((ProxyAllBindable) bindable).getDelegate();
        assertTrue(delegate instanceof AssertBindable,
                "expected proxied AssertBindable but got " + delegate.getClass());
        AssertBindable assertBindable = (AssertBindable) delegate;

        assertTrue(!assertBindable.isParallelizable(),
                "assert operator must not be parallelizable");
        assertNotNull(assertBindable.getSelectBindable());
    }

    // --- schema setup (mirrors TestNormalSql.MyTable) ---

    private CalciteSchema buildSchema() {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.singletonMap("myTable", new MyTable());
            }
        });
        return schema;
    }

    public static class MyTable extends com.sqlrec.common.schema.SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(org.apache.calcite.DataContext root) {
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
