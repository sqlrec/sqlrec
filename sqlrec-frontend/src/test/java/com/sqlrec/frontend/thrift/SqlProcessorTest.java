package com.sqlrec.frontend.thrift;


import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.executor.SqlExecutor;
import com.sqlrec.executor.SqlProcessResult;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@Tag("integration")
public class SqlProcessorTest {
    @Test
    public void testSqlProcessor() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.singletonMap("myTable", new MyTable());
            }
        });

        String function = "test_sql_processor_" + UUID.randomUUID().toString().replace("-", "");
        var metadata = MetadataAccessFactory.getInstance();
        CalciteSchemaFactory.setGlobalSchema(schema);
        JavaFunctionUtils.setSkipHmsQuery(true);
        try {
            SqlExecutor executor = new SqlExecutor();
            for (String sql : List.of(
                    "create sql function " + function,
                    "define input table input1(id int, name string)",
                    "cache table ranked as SELECT NAME, count(*) as cnt FROM input1 where ID > 1 group by NAME",
                    "return ranked",
                    "cache table t1 as SELECT * FROM myTable",
                    "cache table t2 as SELECT NAME, count(*) as cnt FROM myTable where ID > 1 group by NAME")) {
                assertNotNull(executor.executeSqlAsync(sql), sql);
            }

            assertRows(executor, "select * from t1",
                    List.of(List.of(1, "Alice"), List.of(2, "Bob"), List.of(3, "Charlie")));
            List<List<Object>> grouped = List.of(List.of("Bob", 1L), List.of("Charlie", 1L));
            assertRows(executor, "select * from t2", grouped);
            assertRows(executor, "call " + function + "(t1)", grouped);
            assertNotNull(executor.executeSqlAsync("cache table t3 as call " + function + "(t1)"));
            assertRows(executor, "select * from t3", grouped);

            assertRows(executor, "drop sql function " + function, List.of(List.of("drop sql function success")));
        } finally {
            CalciteSchemaFactory.setGlobalSchema(null);
            JavaFunctionUtils.setSkipHmsQuery(false);
            metadata.deleteSqlFunction(function);
        }
    }

    private static void assertRows(SqlExecutor executor, String sql, List<List<Object>> expected) throws Exception {
        SqlProcessResult result = executor.executeSqlAsync(sql);
        assertNotNull(result, sql);
        assertNotNull(result.getEnumerable(), sql);
        var rows = result.getEnumerable().toList().stream().map(Arrays::asList).toList();
        assertEquals(expected.size(), rows.size(), sql);
        assertEquals(new java.util.HashSet<>(expected), new java.util.HashSet<>(rows), sql);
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
