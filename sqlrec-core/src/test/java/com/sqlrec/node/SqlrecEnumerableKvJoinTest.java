package com.sqlrec.node;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.utils.FilterUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.compiler.FunctionCompiler;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.runtime.CallSqlFunctionBindable;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.schema.CalciteSchemaFactory;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

class SqlrecEnumerableKvJoinTest {
    @Test
    void rightJoinPreservesUnmatchedRightRows() throws Exception {
        assertJoin("RIGHT", List.of(1, 2), List.of("[1, 1]", "[null, 3]"));
    }

    @Test
    void fullJoinPreservesUnmatchedRowsFromBothInputs() throws Exception {
        assertJoin("FULL", List.of(1, 2), List.of("[1, 1]", "[2, null]", "[null, 3]"));
    }

    @Test
    void outerJoinsPreserveRightRowsWhenLeftIsEmpty() throws Exception {
        for (String join : List.of("RIGHT", "FULL")) {
            assertJoin(join, List.of(), List.of("[null, 1]", "[null, 3]"));
        }
    }

    @Test
    void innerAndLeftJoinsStillUseKeyLookups() throws Exception {
        assertJoin("INNER", List.of(1, 2), List.of("[1, 1]"));
        assertJoin("LEFT", List.of(1, 2), List.of("[1, 1]", "[2, null]"));
    }

    @Test
    void primaryKeyJoinsUseLookupWhenRightTableCannotScan() throws Exception {
        assertJoin("INNER", List.of(1, 2), List.of("[1, 1]"), new LookupOnlyTable());
        assertJoin("LEFT", List.of(1, 2), List.of("[1, 1]", "[2, null]"), new LookupOnlyTable());
    }

    @Test
    void primaryKeyLeftJoinUsesDeclaredWidthOfWideFunctionInput() throws Exception {
        TestKvTable right = new LookupOnlyTable();
        var rows = callWithWideInput(right, new Object[][]{{1, 42, 888}, {2, 43, 999}},
                "LEFT JOIN R ON input_rows.id = R.ID");

        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{1, 42, 1, 9}, rows.get(0));
        assertArrayEquals(new Object[]{2, 43, null, null}, rows.get(1));
        assertTrue(right.keyLookupUsed);
    }

    @Test
    void nonPrimaryKeyJoinUsesDeclaredWidthOfWideFunctionInput() throws Exception {
        TestKvTable right = new TestKvTable();
        var rows = callWithWideInput(right, new Object[][]{{1, 42, 888}, {10, 43, 999}},
                "INNER JOIN R ON input_rows.id = R.CATEGORY");

        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{10, 43, 3, 10}, rows.getFirst());
        assertFalse(right.keyLookupUsed);
    }

    private static List<Object[]> callWithWideInput(TestKvTable right, Object[][] rows, String join)
            throws Exception {
        CalciteSchema compileSchema = schemaWithRightTable(right);
        FunctionCompiler compiler = new FunctionCompiler(compileSchema, null);
        compiler.compileAllSql(List.of("CREATE SQL FUNCTION join_wide_input",
                "DEFINE INPUT TABLE input_rows(id INT, payload INT)",
                "RETURN SELECT input_rows.id, input_rows.payload, R.ID AS matched_id, R.CATEGORY "
                        + "FROM input_rows " + join));
        var call = new CallSqlFunctionBindable("join_wide_input", List.of("upstream"), compiler.getFunctionBindable());

        CalciteSchema caller = CalciteSchema.createRootSchema(false);
        var fields = new JavaTypeFactoryImpl().builder().add("id", SqlTypeName.INTEGER)
                .add("payload", SqlTypeName.INTEGER).add("weight", SqlTypeName.INTEGER).build().getFieldList();
        caller.add("upstream", new CacheTable("upstream", Linq4j.asEnumerable(rows), fields));
        try (var schemas = mockStatic(CalciteSchemaFactory.class)) {
            schemas.when(CalciteSchemaFactory::createCalciteSchema).thenReturn(schemaWithRightTable(right));
            return call.bind(caller, new ExecuteContextImpl(caller)).toList();
        }
    }

    private static CalciteSchema schemaWithRightTable(TestKvTable right) {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("R", right);
        return schema;
    }

    @Test
    void nonPrimaryKeyJoinsPropagateUnsupportedScanEvenWhenLookupErrorsAreIgnored() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        CalciteSchema database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        var right = new LookupOnlyTable();
        database.add("R", right);

        for (String join : List.of("INNER", "LEFT")) {
            var bindable = NormalSqlCompiler.getNormalSqlBindable(
                    "SELECT L.CATEGORY, R.ID FROM (VALUES (9)) AS L(CATEGORY) "
                            + join + " JOIN R ON L.CATEGORY = R.CATEGORY",
                    schema, Consts.DEFAULT_SCHEMA_NAME);
            var context = new ExecuteContextImpl(schema);
            context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "true");
            assertSame(right.scanFailure, assertThrows(UnsupportedOperationException.class,
                    () -> bindable.bind(schema, context).toList()), join);
        }
    }

    private void assertJoin(String join, List<Integer> leftIds, List<String> expected) throws Exception {
        assertJoin(join, leftIds, expected, new TestKvTable());
    }

    private void assertJoin(String join, List<Integer> leftIds, List<String> expected, TestKvTable right)
            throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        CalciteSchema database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        var fields = new JavaTypeFactoryImpl().builder().add("ID", SqlTypeName.INTEGER).build().getFieldList();
        database.add("L", new CacheTable("L", Linq4j.asEnumerable(
                leftIds.stream().map(id -> new Object[]{id}).toList()), fields));
        database.add("R", right);
        var bindable = NormalSqlCompiler.getNormalSqlBindable(
                "SELECT L.ID AS LI, R.ID AS RI FROM L " + join + " JOIN R ON L.ID = R.ID",
                schema, Consts.DEFAULT_SCHEMA_NAME);
        List<String> actual = bindable.bind(schema, new ExecuteContextImpl(schema)).toList().stream()
                .map(Arrays::toString).sorted().toList();
        assertEquals(expected.stream().sorted().toList(), actual);
        assertEquals(join.equals("INNER") || join.equals("LEFT"), right.keyLookupUsed);
    }

    private static class TestKvTable extends SqlRecKvTable {
        private final List<Object[]> rows = List.of(new Object[]{1, 9}, new Object[]{3, 10});
        private boolean keyLookupUsed;

        TestKvTable() {
            setTableName("R");
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory factory) {
            return factory.builder().add("ID", SqlTypeName.INTEGER)
                    .add("CATEGORY", SqlTypeName.INTEGER).build();
        }

        @Override
        protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
            Object category = RowTransformUtils.convertScalar(
                    FilterUtils.extractPrimaryKeyValue(filters, 1), SqlTypeName.INTEGER);
            return Linq4j.asEnumerable(rows).where(row -> category == null || row[1].equals(category));
        }

        @Override
        public boolean onlyFilterByPrimaryKey() {
            return false;
        }

        @Override
        public int getPrimaryKeyIndex() {
            return 0;
        }

        @Override
        public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keys) {
            keyLookupUsed = true;
            return rows.stream().filter(row -> keys.contains(row[0]))
                    .collect(Collectors.groupingBy(row -> row[0]));
        }

        @Override
        public Collection<?> getModifiableCollection() {
            throw new UnsupportedOperationException();
        }
    }

    private static final class LookupOnlyTable extends TestKvTable {
        private final UnsupportedOperationException scanFailure =
                new UnsupportedOperationException("Full scans are not supported");

        @Override
        public boolean onlyFilterByPrimaryKey() {
            return true;
        }

        @Override
        protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
            throw scanFailure;
        }
    }
}
