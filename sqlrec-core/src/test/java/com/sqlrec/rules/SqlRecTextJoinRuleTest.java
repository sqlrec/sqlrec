package com.sqlrec.rules;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.TextSearchRequest;
import com.sqlrec.common.schema.TextSearchResult;
import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class SqlRecTextJoinRuleTest {
    private final CalciteSchema schema = CalciteSchema.createRootSchema(false);
    private final Documents docs = new Documents();

    @BeforeEach
    void setUp() throws Exception {
        var db = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        var fields = DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), List.of(
                new FieldSchema("rid", "INT"), new FieldSchema("words", "STRING"),
                new FieldSchema("category_ids", "ARRAY<INT>"), new FieldSchema("min_score", "DOUBLE")));
        db.add("requests", CacheTable.fromRows("requests", List.of(
                new Object[]{1, " Red ", List.of(), 0.5d},
                new Object[]{2, "BLUE", List.of(7, 9), 1.0d},
                new Object[]{3, "Green", null, null}), fields.getFieldList()));
        docs.setTableName("docs");
        db.add("docs", docs);
        for (String name : List.of("text_match", "text_match_all", "text_match_phrase", "array_contains")) {
            UdfManager.addFunction(db, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
        }
    }

    @Test
    void keepsModesDistinctAndReusesTheSameScoreWithoutAWhereClause() throws Exception {
        var rows = query("""
                SELECT text_match(q.words, d.title), text_match_all(q.words, d.title),
                       text_match_phrase(q.words, d.title) AS phrase, text_match(q.words, d.title)
                FROM requests q JOIN docs d ON TRUE
                ORDER BY phrase DESC LIMIT 1
                """);
        assertEquals(3, rows.size());
        assertArrayEquals(new Object[]{2d, 1d, 0d, 2d}, rows.getFirst());
        var request = docs.requests.getFirst();
        assertNull(request.getFilter().getCondition());
        assertEquals(3, request.getProjects().size());
        assertEquals(6, request.getOrderBy().getFirst().getFieldIndex());
        var modes = List.of("text_match", "text_match_all", "text_match_phrase");
        for (int i = 0; i < modes.size(); i++) {
            var call = assertInstanceOf(RexCall.class, request.getProjects().get(i));
            assertTrue(call.getOperator().getName().equalsIgnoreCase(modes.get(i)));
            assertEquals(SqlTypeName.DOUBLE, call.getType().getSqlTypeName());
            assertEquals(" Red ", request.getFilter().value(call.getOperands().getFirst()));
        }
    }

    @Test
    void sharesComputedWordsAcrossMatchAndScoresAndKeepsOutputOrdinals() throws Exception {
        var rows = query("""
                SELECT q.rid, d.id, q.words, text_match(LOWER(TRIM(q.words)), d.title) AS title_score,
                       text_match(LOWER(TRIM(q.words)), d.body) AS body_score
                FROM requests q JOIN docs d ON TRUE
                WHERE text_match_phrase(LOWER(TRIM(q.words)), d.title, d.body) > 0
                  AND text_match(LOWER(TRIM(q.words)), d.title) >= q.min_score
                ORDER BY title_score DESC, d.id LIMIT 5
                """);
        // The connector sees the original comparison, including the NULL parameter.
        assertEquals(3, docs.requests.size());
        assertArrayEquals(new Object[]{1, 42, " Red ", 2d, 1d}, rows.getFirst());
        assertArrayEquals(new Object[]{2, 42, "BLUE", 2d, 1d}, rows.get(1));
        for (int i = 0; i < 3; i++) {
            var request = docs.requests.get(i);
            assertEquals(5, request.getTopK());
            assertEquals(2, request.getOrderBy().size());
            assertEquals(4, request.getOrderBy().getFirst().getFieldIndex());
            assertEquals(RelFieldCollation.Direction.DESCENDING, request.getOrderBy().getFirst().getDirection());
            assertEquals(0, request.getOrderBy().getLast().getFieldIndex());
            assertEquals(RelFieldCollation.Direction.ASCENDING, request.getOrderBy().getLast().getDirection());
            var filter = request.getFilter();
            var parts = RelOptUtil.conjunctions(filter.getCondition());
            var comparison = (RexCall) parts.stream().filter(p -> p.isA(SqlKind.GREATER_THAN_OR_EQUAL))
                    .findFirst().orElseThrow();
            assertEquals(4, ((RexInputRef) comparison.getOperands().getFirst()).getIndex());
            assertEquals(new Double[]{0.5d, 1d, null}[i], filter.value(comparison.getOperands().get(1)));
            var positive = (RexCall) parts.stream().filter(p -> p.isA(SqlKind.GREATER_THAN)).findFirst().orElseThrow();
            assertEquals(6, ((RexInputRef) positive.getOperands().getFirst()).getIndex());
            assertEquals(3, request.getProjects().size());
            var match = (RexCall) request.getProjects().get(2);
            assertTrue(match.getOperator().getName().equalsIgnoreCase("text_match_phrase"));
            assertEquals(3, match.getOperands().size());
            var term = assertInstanceOf(RexDynamicParam.class, match.getOperands().getFirst());
            assertEquals(List.of("red", "blue", "green").get(i), filter.value(term));
            for (int j = 0; j < 2; j++) {
                var score = assertInstanceOf(RexCall.class, request.getProjects().get(j));
                var field = assertInstanceOf(RexInputRef.class, match.getOperands().get(j + 1));
                assertEquals(j + 1, field.getIndex());
                assertTrue(score.getOperator().getName().equalsIgnoreCase("text_match"));
                assertEquals(List.of(term, field), score.getOperands());
            }
        }
    }

    @Test
    void keepsScorePredicatesInWhereAndPreservesMixedSortOrder() throws Exception {
        var rows = query("""
                SELECT q.rid, text_match(q.words, d.title) AS ts, text_match(q.words, d.body) AS bs
                FROM requests q JOIN docs d ON TRUE
                WHERE text_match(q.words, d.body) >= q.min_score
                  AND text_match(q.words, d.title) >= 0
                  AND text_match(q.words, d.body) >= 0.75
                ORDER BY bs DESC, d.category, ts ASC LIMIT 2
                """);
        assertEquals(3, rows.size());
        var request = docs.requests.getFirst();
        assertEquals(2, request.getProjects().size());
        var columns = RelOptUtil.conjunctions(request.getFilter().getCondition()).stream()
                .filter(p -> p.isA(SqlKind.GREATER_THAN_OR_EQUAL))
                .map(p -> ((RexInputRef) ((RexCall) p).getOperands().getFirst()).getIndex()).sorted().toList();
        assertEquals(List.of(4, 5, 5), columns);
        var order = docs.requests.getFirst().getOrderBy();
        assertEquals(List.of(5, 3, 4), order.stream().map(RelFieldCollation::getFieldIndex).toList());
        assertEquals(RelFieldCollation.Direction.DESCENDING, order.getFirst().getDirection());
        assertEquals(RelFieldCollation.Direction.ASCENDING, order.getLast().getDirection());
    }

    @Test
    void keepsHiddenRankingAndFilterScoresSeparate() throws Exception {
        var rows = query("""
                SELECT d.id FROM requests q JOIN docs d ON TRUE
                WHERE q.rid = 1 AND text_match(q.words, d.title) >= 1
                ORDER BY text_match(q.words, d.body) DESC LIMIT 1
                """);
        assertArrayEquals(new Object[]{42}, rows.getFirst());
        var request = docs.requests.getFirst();
        int body = request.getOrderBy().getFirst().getFieldIndex() - 4;
        assertEquals(2, request.getProjects().size());
        var ranked = (RexCall) request.getProjects().get(body);
        assertEquals(2, ((RexInputRef) ranked.getOperands().get(1)).getIndex());
        var comparison = (RexCall) RelOptUtil.conjunctions(request.getFilter().getCondition()).stream()
                .filter(p -> p.isA(SqlKind.GREATER_THAN_OR_EQUAL)).findFirst().orElseThrow();
        assertEquals(4 + (1 - body), ((RexInputRef) comparison.getOperands().getFirst()).getIndex());
    }

    @Test
    void bindsOnlySelectedCategoriesAndKeepsLocalFiltersOffTheConnector() throws Exception {
        var rows = query("""
                SELECT q.rid, d.id FROM requests q JOIN docs d ON TRUE
                WHERE q.rid < 3 AND (CARDINALITY(q.category_ids) = 0 OR array_contains(q.category_ids, d.category))
                ORDER BY d.id LIMIT 1
                """);
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{1, 42}, rows.getFirst());
        assertArrayEquals(new Object[]{2, 42}, rows.getLast());
        assertEquals(2, docs.requests.size());
        for (var request : docs.requests) {
            assertEquals(1, request.getTopK());
            assertTrue(request.getProjects().isEmpty());
            assertEquals(1, request.getOrderBy().size());
            assertEquals(0, request.getOrderBy().getFirst().getFieldIndex());
            assertEquals(RelFieldCollation.Direction.ASCENDING, request.getOrderBy().getFirst().getDirection());
        }
        assertNull(docs.requests.getFirst().getFilter().getCondition());
        var filter = docs.requests.getLast().getFilter();
        var contains = assertInstanceOf(RexCall.class, filter.getCondition());
        assertTrue(contains.getOperator().getName().equalsIgnoreCase("array_contains"));
        assertEquals(2, contains.getOperands().size());
        var categories = assertInstanceOf(RexDynamicParam.class, contains.getOperands().getFirst());
        assertEquals(List.of(7, 9), filter.value(categories));
        assertEquals(3, ((RexInputRef) contains.getOperands().get(1)).getIndex());
    }

    @Test
    void validatesTheWholeTemplateBeforeBindingSpecialValues() {
        docs.rejectOr = true;
        assertRejected("q.rid = 1 OR d.id > q.rid + 10", "unsupported document branch");
    }

    @Test
    void rejectsRequestOnlyScoresBeforeExecutingTheLeftInput() {
        assertRejected("text_match(q.words, d.title) > 0 AND text_match(q.words, q.words) > 1",
                "requires a document column");
        assertRejected("text_match(q.words, d.title) > 0 AND (q.rid = 1 OR text_match(q.words, q.words) >= 1)",
                "requires a document column");
        assertRejected("text_match(q.words, d.title) > 0 AND text_match(q.words, q.words) >= 1",
                "requires a document column");
    }

    private void assertRejected(String predicate, String message) {
        String sql = "SELECT d.id FROM requests q JOIN docs d ON TRUE WHERE " + predicate + " ORDER BY d.id LIMIT 1";
        var error = assertThrows(RuntimeException.class, () -> compile(sql));
        assertTrue(ExceptionUtils.getRootCauseMessage(error).contains(message), error::toString);
        assertTrue(docs.requests.isEmpty());
    }

    private BindableInterface compile(String sql) throws Exception {
        return new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
    }

    private List<Object[]> query(String sql) throws Exception {
        var plan = compile(sql);
        assertTrue(plan.getPhysicalPlan().contains("SqlrecEnumerableTextLookupJoin"), plan::getPhysicalPlan);
        return plan.bind(new ExecuteContextImpl(schema)).toList();
    }

    // Like OpenSearch, use a KV table so the compiler registers the text lookup rules.
    public static class Documents extends SqlRecKvTable implements TextSearchable {
        private final List<TextSearchRequest> requests = new ArrayList<>();
        private boolean rejectOr;

        @Override public RelDataType getRowType(RelDataTypeFactory types) {
            return types.builder().add("id", SqlTypeName.INTEGER).add("title", SqlTypeName.VARCHAR)
                    .add("body", SqlTypeName.VARCHAR).add("category", SqlTypeName.INTEGER).build();
        }

        @Override public int getPrimaryKeyIndex() {
            return 0;
        }

        @Override public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keys) {
            throw new AssertionError("Text lookup must not fetch documents by primary key");
        }

        @Override public Collection<?> getModifiableCollection() {
            throw new UnsupportedOperationException("Document table is read-only");
        }

        @Override protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
            throw new AssertionError("Text lookup must not scan the document table");
        }

        @Override public void validateTextSearch(RexNode condition, List<RexNode> projects,
                                                 List<RelFieldCollation> orderBy) {
            if (rejectOr && condition.isA(SqlKind.OR)) throw new IllegalArgumentException("unsupported document branch");
        }

        @Override public List<TextSearchResult> searchByTextImpl(TextSearchRequest request) {
            requests.add(request);
            Object[] values = new Object[request.getProjects().size()];
            for (int i = 0; i < values.length; i++) values[i] = 2d - i;
            return List.of(new TextSearchResult(new Object[]{42, "title", "body", 7}, values));
        }
    }
}
