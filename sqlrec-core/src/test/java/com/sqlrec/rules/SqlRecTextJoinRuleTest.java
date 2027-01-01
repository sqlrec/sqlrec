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
        for (String name : List.of("text_match", "text_match_phrase", "text_score", "array_contains")) {
            UdfManager.addFunction(db, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
        }
    }

    @Test
    void sharesComputedWordsAcrossMatchAndScoresAndKeepsOutputOrdinals() throws Exception {
        var rows = query("""
                SELECT q.rid, d.id, q.words, text_score(LOWER(TRIM(q.words)), d.title) AS title_score,
                       text_score(LOWER(TRIM(q.words)), d.body) AS body_score
                FROM requests q JOIN docs d ON TRUE
                WHERE text_match_phrase(LOWER(TRIM(q.words)), d.title, d.body)
                  AND text_score(LOWER(TRIM(q.words)), d.title) >= q.min_score
                ORDER BY title_score DESC, d.id LIMIT 5
                """);
        // The third request has no score threshold value and must not reach the table.
        assertEquals(2, docs.requests.size());
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{1, 42, " Red ", 2d, 1d}, rows.getFirst());
        assertArrayEquals(new Object[]{2, 42, "BLUE", 2d, 1d}, rows.getLast());
        for (int i = 0; i < 2; i++) {
            var request = docs.requests.get(i);
            assertEquals(5, request.getTopK());
            assertEquals(i == 0 ? 0.5d : 1.0d, request.getMinScore().doubleValue());
            assertEquals(2, request.getOrderBy().size());
            assertEquals(4, request.getOrderBy().getFirst().getFieldIndex());
            assertEquals(RelFieldCollation.Direction.DESCENDING, request.getOrderBy().getFirst().getDirection());
            assertEquals(0, request.getOrderBy().getLast().getFieldIndex());
            assertEquals(RelFieldCollation.Direction.ASCENDING, request.getOrderBy().getLast().getDirection());
            var filter = request.getFilter();
            var match = assertInstanceOf(RexCall.class, filter.getCondition());
            assertTrue(match.getOperator().getName().equalsIgnoreCase("text_match_phrase"));
            assertEquals(3, match.getOperands().size());
            var term = assertInstanceOf(RexDynamicParam.class, match.getOperands().getFirst());
            assertEquals(i == 0 ? "red" : "blue", filter.value(term));
            assertEquals(2, request.getScores().size());
            for (int j = 0; j < 2; j++) {
                var score = request.getScores().get(j);
                var field = assertInstanceOf(RexInputRef.class, match.getOperands().get(j + 1));
                assertEquals(j + 1, field.getIndex());
                assertEquals(match.getOperator(), score.getOperator());
                assertEquals(List.of(term, field), score.getOperands());
            }
        }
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
            assertTrue(request.getScores().isEmpty());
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
    void rejectsInvalidTextBindingsBeforeLookingUpDocuments() {
        assertRejected("q.words IS NULL OR text_match(q.words, d.title)", "positive text_match");
        assertRejected("text_match(q.words, q.words)", "requires a document column");
        assertRejected("text_match(q.words, d.title) AND text_score(q.words, d.body) >= 1",
                "No matching WHERE clause");
        assertRejected("text_match(q.words, d.title) AND text_score(q.words, d.title) >= d.id",
                "numeric request column");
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

        @Override public void validateFilter(RexNode condition) {
            if (rejectOr && condition.isA(SqlKind.OR)) throw new IllegalArgumentException("unsupported document branch");
        }

        @Override public List<TextSearchResult> searchByTextImpl(TextSearchRequest request) {
            requests.add(request);
            double[] scores = request.getScores().isEmpty() ? new double[0] : new double[]{2d, 1d};
            return List.of(new TextSearchResult(new Object[]{42, "title", "body", 7}, scores));
        }
    }
}
