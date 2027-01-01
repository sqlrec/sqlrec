package com.sqlrec.rules;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.schema.VectorSearchRequest;
import com.sqlrec.common.schema.VectorSearchResult;
import com.sqlrec.common.schema.VectorSearchable;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SqlRecVectorJoinRuleTest {
    private CalciteSchema schema;
    private TestVectorTable vectorTable;

    @BeforeEach
    public void setUp() throws Exception {
        vectorTable = new TestVectorTable();
        vectorTable.setTableName("vector_table");
        schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                Map<String, Table> tables = new HashMap<>();
                tables.put("left_table", new LeftTable());
                tables.put("vector_table", vectorTable);
                return tables;
            }
        });
        UdfManager.addFunction(
                schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false),
                "ip",
                "com.sqlrec.udf.scalar.IpFunction");
    }

    @Test
    public void executesLookupWithoutScanningRightTableAndPushesFilter() throws Exception {
        String sql = "select left_table.id as user_id, vector_table.id as item_id, "
                + "vector_table.category, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table on 1=1 "
                + "where vector_table.category = left_table.category "
                + "order by ip(left_table.embedding, vector_table.embedding) limit 2";

        BindableInterface bindable = compile(sql);
        List<Object[]> rows = bindable.bind(new ExecuteContextImpl(schema)).toList();

        assertTrue(bindable.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"));
        assertTrue(bindable.getPhysicalPlan().contains("EnumerableTableScan(table=[[default, left_table]])"));
        assertTrue(bindable.getPhysicalPlan().contains("EnumerableTableScan(table=[[default, vector_table]])"));
        assertEquals(0, vectorTable.scanCount);
        assertEquals(2, vectorTable.requests.size());
        assertEquals(2, vectorTable.requests.get(0).getTopK());
        assertCategoryRows(rows);
        assertEquals("book", boundCategory(vectorTable.requests.get(0)));
        assertEquals("movie", boundCategory(vectorTable.requests.get(1)));
    }

    private static void assertCategoryRows(List<Object[]> rows) {
        assertEquals(4, rows.size());
        assertArrayEquals(new Object[]{1, 101, "book", .9d}, rows.get(0));
        assertArrayEquals(new Object[]{1, 102, "book", .8d}, rows.get(1));
        assertArrayEquals(new Object[]{2, 201, "movie", .9d}, rows.get(2));
        assertArrayEquals(new Object[]{2, 202, "movie", .8d}, rows.get(3));
    }

    @Test
    void computesRequestExpressionsWithoutLeakingProjectionColumns() throws Exception {
        var plan = compile("""
                SELECT q.id, d.id AS item_id, q.category, ip(q.embedding, d.embedding) AS similarity
                FROM left_table q JOIN vector_table d ON TRUE
                WHERE (q.id = 1 OR d.category = LOWER(TRIM(q.category)))
                  AND d.id >= (q.id + 1) * 10
                ORDER BY similarity DESC LIMIT 2
                """);
        var rows = plan.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(2, vectorTable.requests.size());
        assertCategoryRows(rows);
        var first = vectorTable.requests.getFirst().getFilter();
        assertEquals(20, boundValue(first, first.getCondition(), SqlKind.GREATER_THAN_OR_EQUAL, 0));
        var second = vectorTable.requests.getLast().getFilter();
        var and = assertInstanceOf(RexCall.class, second.getCondition());
        assertEquals(SqlKind.AND, and.getKind());
        assertEquals(2, and.getOperands().size());
        var category = and.getOperands().stream().filter(term -> term.isA(SqlKind.EQUALS))
                .findFirst().orElseThrow();
        var minimum = and.getOperands().stream().filter(term -> term.isA(SqlKind.GREATER_THAN_OR_EQUAL))
                .findFirst().orElseThrow();
        assertEquals("movie", boundValue(second, category, SqlKind.EQUALS, 1));
        assertEquals(30, boundValue(second, minimum, SqlKind.GREATER_THAN_OR_EQUAL, 0));
    }

    @Test
    void optionalCategoryGuardCanRemoveTheEntireVectorFilterForOneRequest() throws Exception {
        var plan = compile("""
                SELECT q.id, d.id AS item_id, ip(q.embedding, d.embedding) AS similarity
                FROM left_table q JOIN vector_table d ON TRUE
                WHERE q.category = 'book' OR d.category = q.category
                ORDER BY similarity DESC LIMIT 2
                """);
        var rows = plan.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(4, rows.size());
        assertEquals(2, vectorTable.requests.size());
        assertNull(vectorTable.requests.getFirst().getFilter().getCondition());
        var second = vectorTable.requests.getLast();
        assertEquals("movie", boundCategory(second));
        assertEquals(0, vectorTable.scanCount);
    }

    @Test
    public void rejectsMultipleVectorSortFieldsBeforeScan() {
        String sql = "select vector_table.id as item_id, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table on 1=1 order by ";
        for (String order : List.of("score desc, item_id limit 2", "item_id, score desc limit 2 offset 0",
                "score desc, item_id limit 2 offset 1")) {
            var error = assertThrows(RuntimeException.class, () -> compile(sql + order));
            assertTrue(ExceptionUtils.getRootCauseMessage(error)
                    .contains("Vector lookup only supports one ORDER BY expression"));
        }
        assertEquals(0, vectorTable.scanCount);
        assertTrue(vectorTable.requests.isEmpty());
    }

    @Test
    public void zeroOffsetPreservesPerRowTopKAndNonzeroOffsetFailsBeforeScan() throws Exception {
        String sql = "select left_table.id as user_id, vector_table.id as item_id, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table on 1=1 order by score desc limit 2 offset ";

        var error = assertThrows(RuntimeException.class, () -> compile(sql + "1"));
        assertTrue(ExceptionUtils.getRootCauseMessage(error).contains("Vector lookup only supports OFFSET 0"));

        var bindable = compile(sql + "0");
        var rows = bindable.bind(new ExecuteContextImpl(schema)).toList();
        assertEquals(List.of(1, 1, 2, 2), rows.stream().map(row -> row[0]).toList());
        assertEquals(2, vectorTable.requests.size());
        assertEquals(0, vectorTable.scanCount);
    }

    @Test
    public void executesLookupWithoutFilterAndConsumesDescendingSort() throws Exception {
        String sql = "select left_table.id as user_id, vector_table.id as item_id, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table on 1=1 "
                + "order by ip(left_table.embedding, vector_table.embedding) desc limit 2";

        BindableInterface bindable = compile(sql);
        List<Object[]> rows = bindable.bind(new ExecuteContextImpl(schema)).toList();

        assertTrue(bindable.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"));
        assertFalse(bindable.getPhysicalPlan().contains("EnumerableSort"));
        assertEquals(0, vectorTable.scanCount);
        assertEquals(2, vectorTable.requests.size());
        assertTrue(vectorTable.requests.stream()
                .allMatch(request -> request.getFilter().getCondition() == null));
        assertEquals(4, rows.size());
        assertArrayEquals(new Object[]{1, 101, 0.9d}, rows.get(0));
        assertArrayEquals(new Object[]{2, 202, 0.8d}, rows.get(3));
    }

    @Test
    public void rebuildsLeftFilterAndPushesCorrelatedFilter() throws Exception {
        String sql = "select left_table.id as user_id, vector_table.id as item_id, "
                + "vector_table.category, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table on 1=1 "
                + "where left_table.id = 2 "
                + "and vector_table.category = left_table.category "
                + "order by ip(left_table.embedding, vector_table.embedding) limit 2";

        BindableInterface bindable = compile(sql);
        List<Object[]> rows = bindable.bind(new ExecuteContextImpl(schema)).toList();

        assertTrue(bindable.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"));
        assertTrue(bindable.getPhysicalPlan().contains("EnumerableCalc"));
        assertEquals(0, vectorTable.scanCount);
        assertEquals(1, vectorTable.requests.size());
        assertEquals("movie", boundCategory(vectorTable.requests.get(0)));
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{2, 201, "movie", 0.9d}, rows.get(0));
        assertArrayEquals(new Object[]{2, 202, "movie", 0.8d}, rows.get(1));
    }

    @Test
    public void fallsBackWhenVectorPlanCannotBeExtracted() throws Exception {
        String sql = "select left_table.id as user_id, vector_table.id as item_id, "
                + "ip(left_table.embedding, vector_table.embedding) as score "
                + "from left_table join vector_table "
                + "on left_table.id = vector_table.id "
                + "order by ip(left_table.embedding, vector_table.embedding) limit 2";

        BindableInterface bindable = compile(sql);

        assertFalse(bindable.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"));
        assertTrue(bindable.getPhysicalPlan().contains("SqlrecEnumerableKvJoin"));
    }

    private static Object boundCategory(VectorSearchRequest request) {
        var filter = request.getFilter();
        return boundValue(filter, filter.getCondition(), SqlKind.EQUALS, 1);
    }

    private static Object boundValue(BoundFilter filter, RexNode term, SqlKind kind, int fieldIndex) {
        var comparison = assertInstanceOf(RexCall.class, term);
        assertEquals(kind, comparison.getKind());
        var operands = comparison.getOperands();
        assertEquals(2, operands.size());
        int field = kind == SqlKind.EQUALS && operands.getFirst() instanceof RexDynamicParam ? 1 : 0;
        assertEquals(fieldIndex, assertInstanceOf(RexInputRef.class, operands.get(field)).getIndex());
        return filter.value(assertInstanceOf(RexDynamicParam.class, operands.get(1 - field)));
    }

    private BindableInterface compile(String sql) throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse(sql);
        return new CompileManager().compileSql(
                sqlNode, schema, Consts.DEFAULT_SCHEMA_NAME, sql);
    }

    public static class LeftTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(new Object[][]{
                    {1, "book", Arrays.asList("Action"), Arrays.asList(0.1f, 0.2f)},
                    {2, "movie", Arrays.asList("Drama"), Arrays.asList(0.3f, 0.4f)}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return rowType(typeFactory);
        }
    }

    public static class TestVectorTable extends SqlRecKvTable implements VectorSearchable {
        private final List<VectorSearchRequest> requests = new ArrayList<>();
        private int scanCount;

        @Override
        protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
            scanCount++;
            throw new AssertionError("Vector lookup must not scan the right table");
        }

        @Override
        public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keySet) {
            return Collections.emptyMap();
        }

        @Override
        public int getPrimaryKeyIndex() {
            return 0;
        }

        @Override
        public @Nullable Collection getModifiableCollection() {
            return new ArrayList();
        }

        @Override
        public List<VectorSearchResult> searchByEmbeddingImpl(VectorSearchRequest request) {
            requests.add(request);
            int leftId = request.getEmbedding().getFirst() < 0.2f ? 1 : 2;
            String category = leftId == 1 ? "book" : "movie";
            return Arrays.asList(
                    new VectorSearchResult(
                            new Object[]{
                                    leftId * 100 + 1,
                                    category,
                                    Arrays.asList("first"),
                                    Arrays.asList(0.5f, 0.6f)},
                            0.9d),
                    new VectorSearchResult(
                            new Object[]{
                                    leftId * 100 + 2,
                                    category,
                                    Arrays.asList("second"),
                                    Arrays.asList(0.7f, 0.8f)},
                            0.8d));
        }

        @Override
        public void validateFilter(RexNode condition) {
            assertNotNull(condition);
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return rowType(typeFactory);
        }
    }

    private static RelDataType rowType(RelDataTypeFactory typeFactory) {
        return typeFactory.builder()
                .add("id", SqlTypeName.INTEGER)
                .add("category", SqlTypeName.VARCHAR)
                .add("tags", typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.VARCHAR), -1))
                .add("embedding", typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.FLOAT), -1))
                .build();
    }
}
