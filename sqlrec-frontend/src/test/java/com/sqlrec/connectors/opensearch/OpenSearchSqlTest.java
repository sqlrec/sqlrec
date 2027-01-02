package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
@Timeout(60)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OpenSearchSqlTest {
    private static final String MATCH = "text_match(q.words, d.title, d.body) > 0";
    private static final String FROM = " FROM requests q JOIN docs d ON TRUE WHERE ";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final OpenSearchTestIndex index = new OpenSearchTestIndex();
    private final CalciteSchema root = CalciteSchema.createRootSchema(false);
    private OpenSearchCalciteTable table;

    @BeforeAll
    void setup() throws Exception {
        var db = root.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        table = index.create();
        db.add("docs", table);
        for (String name : List.of("text_match", "text_match_all", "text_match_phrase",
                "array_contains", "array_contains_any", "array_contains_all")) {
            UdfManager.addFunction(db, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
        }
        var inputs = DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), List.of(
                new FieldSchema("rid", "INT"), new FieldSchema("words", "STRING"),
                new FieldSchema("lang", "STRING"), new FieldSchema("since_ms", "BIGINT"),
                new FieldSchema("seen", "ARRAY<BIGINT>"), new FieldSchema("topics", "ARRAY<STRING>"),
                new FieldSchema("lookup_id", "BIGINT"))).getFieldList();
        Object[] first = {1, "red fox", "en", 200L, List.of(102L), List.of("forest", "canine"), 101L};
        db.add("requests", CacheTable.fromRows("requests", List.<Object[]>of(first), inputs));
        db.add("batch", CacheTable.fromRows("batch", List.of(first,
                new Object[]{2, "absent", "en", 0L, List.of(), List.of(), 999L},
                new Object[]{3, "  ", "en", 0L, List.of(), List.of(), null},
                new Object[]{4, null, "fr", 0L, List.of(), List.of(), 101L},
                new Object[]{5, "blue", "en", 100L, List.of(), List.of("river"), 104L},
                new Object[]{6, "fox", null, 300L, null, null, 105L}), inputs));
        db.add("empty_requests", CacheTable.fromRows("empty_requests", List.of(), inputs));
        ConnectorSqlMatrix.addProductRequests(root);

        var thresholds = DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), List.of(
                new FieldSchema("rid", "INT"), new FieldSchema("words", "STRING"),
                new FieldSchema("min_score", "DOUBLE"))).getFieldList();
        db.add("thresholds", CacheTable.fromRows("thresholds", List.of(
                new Object[]{1, "red fox", 0d}, new Object[]{2, "red fox", null},
                new Object[]{3, "red fox", 0.001d}, new Object[]{4, "red fox", 999d},
                new Object[]{5, "blue", 0.001d}), thresholds));
    }

    @AfterAll
    void deleteIndex() throws Exception {
        index.close();
    }

    private BindableInterface compile(String sql) throws Exception {
        return new CompileManager().compileSql(SqlRecSqlParser.parse(sql), root, Consts.DEFAULT_SCHEMA_NAME, sql);
    }

    private List<Object[]> query(String sql) throws Exception {
        var plan = compile(sql);
        assertTrue(plan.getPhysicalPlan().contains("SqlrecEnumerableTextLookupJoin"), plan::getPhysicalPlan);
        return execute(plan);
    }

    private List<Object[]> execute(BindableInterface plan) {
        var context = new ExecuteContextImpl(root);
        context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
        return plan.bind(context).toList();
    }

    private void assertRows(String sql, Object[]... expected) throws Exception {
        assertResult(sql, query(sql), expected);
    }

    private void assertKeyRows(String sql, Object[]... expected) throws Exception {
        var plan = compile(sql);
        assertFalse(plan.getPhysicalPlan().contains("SqlrecEnumerableTextLookupJoin"), plan::getPhysicalPlan);
        assertResult(sql, execute(plan), expected);
    }

    private static void assertResult(String sql, List<Object[]> rows, Object[]... expected) {
        assertEquals(expected.length, rows.size(), () -> sql + " => " + Arrays.deepToString(rows.toArray()));
        for (int i = 0; i < expected.length; i++) assertArrayEquals(expected[i], rows.get(i), sql);
    }

    private void assertIds(String condition, long... expected) throws Exception {
        String sql = "SELECT d.id" + FROM + condition + " ORDER BY d.id LIMIT 20";
        assertEquals(Arrays.stream(expected).boxed().toList(), query(sql).stream().map(row -> row[0]).toList(), sql);
    }

    @Test
    void matchesTermsAllWordsAndPhrasesWithinEachField() throws Exception {
        assertIds("text_match(q.words, d.title) > 0", 101, 103, 104, 105, 106, 107);
        assertIds("text_match_all(q.words, d.title) > 0", 101, 103, 104);
        assertIds("text_match_phrase(q.words, d.title) > 0", 101);
        assertIds(MATCH, 101, 102, 103, 104, 105, 106, 107);
        // 105 has one word in each field. Neither field contains both.
        assertIds("text_match_all(q.words, d.title, d.body) > 0", 101, 102, 103, 104);
        assertIds("text_match_phrase(q.words, d.title, d.body) > 0", 101, 102, 103);
        assertIds("text_match_phrase('无线耳机', d.title) > 0", 109);
        assertIds("text_match('missing', d.title) > 0");
    }

    @Test
    void keepsTopKPerInputAcrossEmptyNullAndUnmatchedSearches() throws Exception {
        String sql = "SELECT q.rid, d.id FROM batch q JOIN docs d ON 1=1 WHERE " + MATCH
                + " ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2";
        assertRows(sql, new Object[]{1, 107L}, new Object[]{1, 102L}, new Object[]{5, 102L},
                new Object[]{5, 104L}, new Object[]{6, 102L}, new Object[]{6, 105L});
        long searches = searchCount();
        assertRows(sql.replace("WHERE ", "WHERE q.rid IN (3, 4) AND "));
        assertRows(sql.replace("batch", "empty_requests"));
        assertEquals(searches, searchCount(), "Empty requests, blank and NULL terms should skip OpenSearch");
    }

    private long searchCount() throws Exception {
        var count = index.request("GET", "/_stats/search", "").at("/_all/primaries/search/query_total");
        assertTrue(count.isIntegralNumber());
        return count.longValue();
    }

    @ParameterizedTest
    @CsvSource({"text_match, or", "text_match_all, and"})
    void returnsIndividualAndBestFieldScoresInProjectionOrder(String function, String operator) throws Exception {
        var rows = query("""
                SELECT d.id, %1$s(q.words,d.body), %1$s(q.words,d.title), %1$s(q.words,d.title,d.body) AS total_score
                FROM requests q JOIN docs d ON TRUE
                WHERE %1$s(q.words,d.title,d.body) > 0
                ORDER BY total_score DESC, d.id LIMIT 10
                """.formatted(function));
        var terms = Map.of("query", "red fox", "operator", operator);
        var titles = nativeScores(Map.of("match", Map.of("title", terms)));
        var bodies = nativeScores(Map.of("match", Map.of("body", terms)));
        var expected = operator.equals("and") ? List.of(101L, 102L, 103L, 104L)
                : List.of(101L, 102L, 103L, 104L, 105L, 106L, 107L);
        assertEquals(expected, rows.stream().map(row -> (Long) row[0]).sorted().toList());
        double previous = Double.POSITIVE_INFINITY;
        for (Object[] row : rows) {
            double title = titles.getOrDefault(row[0], 0d);
            double body = bodies.getOrDefault(row[0], 0d);
            assertTrue(title > 0 || body > 0);
            assertEquals(body, (Double) row[1], 1e-6);
            assertEquals(title, (Double) row[2], 1e-6);
            assertEquals(Math.max(title, body), (Double) row[3], 1e-6);
            assertTrue((Double) row[3] <= previous);
            previous = (Double) row[3];
        }
    }

    private Map<Long, Double> nativeScores(Map<String, ?> query) throws Exception {
        String json = JSON.writeValueAsString(Map.of("query", query));
        Map<Long, Double> result = new HashMap<>();
        for (JsonNode hit : index.request("POST", "/_search", json).path("hits").path("hits")) {
            result.put(hit.path("_source").get("id").longValue(), hit.get("_score").doubleValue());
        }
        return result;
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            d.category = 7                                  | 101 103 105
            d.category <> 7                                 | 102 104 106 107
            d.category IN (7,9)                             | 101 102 103 104 105
            d.category NOT IN (7,9)                         | 106 107
            d.id IN (101,103,105)                           | 101 103 105
            d.lang IN ('fr','en')                           | 101 102 103 104 106 107
            d.category = 7 OR d.category = 9                 | 101 102 103 104 105
            d.active AND d.published BETWEEN 100 AND 500    | 101 102 104
            d.published >= 300 AND d.published <= 500       | 102 103 104 105
            d.published BETWEEN q.since_ms AND 400          | 103 104
            d.published BETWEEN 300 AND 500                 | 102 103 104 105
            d.published > 300 AND d.published <= 500        | 102 104 105
            300 <= d.published AND 500 > d.published        | 103 104
            d.lang = q.lang AND d.published >= q.since_ms   | 102 104 107
            q.since_ms < d.published AND d.active           | 102 104
            NOT d.active                                    | 103 105 107
            d.lang IS NULL                                  | 105
            d.published IS NOT NULL                         | 101 102 103 104 105 107
            d.lang <> 'en'                                  | 103
            d.lang NOT IN ('fr','zh')                       | 101 102 104 106 107
            d.lang LIKE 'e%'                                | 101 102 104 106 107
            d.lang LIKE '_r'                                | 103
            d.lang LIKE q.lang                              | 101 102 104 106 107
            d.lang NOT LIKE 'e%'                            | 103
            d.id > d.published                              | 101
            d.price - d.published >= q.since_ms             | 101
            (d.price - d.published) * 2 >= 500              | 101
            (d.price + 50) * 2 >= 700                       | 101 104 107
            CAST(d.category AS BIGINT) + d.id = 108         | 101
            LOWER(TRIM(d.lang)) = q.lang                    | 101 102 104 106 107
            NOT (UPPER(d.lang) = 'EN')                      | 103
            CHAR_LENGTH(d.title) = 7                        | 101 104
            COALESCE(d.published, 0) < 200                  | 101 106
            CASE WHEN d.active THEN d.price ELSE 0 END >= 300 | 101 104
            (CASE WHEN d.lang IS NOT NULL THEN d.price ELSE CAST(d.lang AS BIGINT) END) + 1 >= 301 | 101 104 107
            CASE WHEN d.active AND d.published > 100 THEN d.price ELSE 0 END >= 300 | 104
            CASE WHEN d.active AND d.published > 100 THEN 0 ELSE d.price END = 100 | 106
            (d.published > 100) IS TRUE                     | 102 103 104 105 107
            (d.published > 100) IS NOT TRUE                 | 101 106
            (d.published > 100) IS FALSE                    | 101
            (d.published > 100) IS NOT FALSE                | 102 103 104 105 106 107
            CARDINALITY(d.tags) = 0                         | 105
            CARDINALITY(d.tags) > 1                         | 101 102 103
            NOT array_contains(d.tags, 'forest')            | 102 104 105 107
            NOT array_contains_any(d.tags, q.topics)        | 102 104 105 107
            NOT array_contains_all(d.tags, q.topics)        | 102 103 104 105 106 107
            (d.lang = 'fr' OR d.lang IS NULL) AND d.category = 7 | 103 105
            NOT (d.category = 9 OR d.published < 300)       | 103 105 107
            array_contains(d.tags, 'forest')                | 101 103 106
            array_contains_any(d.tags, q.topics)            | 101 103 106
            array_contains_all(d.tags, q.topics)            | 101
            array_contains_any(d.tags, ARRAY['city','river']) | 104 107
            array_contains_all(d.tags, ARRAY['forest','active']) | 103
            array_contains(q.seen, d.id)                    | 102
            array_contains(ARRAY[101,105], d.id)            | 101 105
            NOT array_contains(q.seen, d.id)                | 101 103 104 105 106 107
            NOT array_contains(ARRAY[101,105], d.id)        | 102 103 104 106 107
            array_contains(ARRAY[q.lookup_id,102], d.id)    | 101 102
            """)
    void pushesCompletePredicate(String predicate, String expected) throws Exception {
        long[] ids = Arrays.stream(expected.split(" ")).mapToLong(Long::parseLong).toArray();
        assertIds(MATCH + " AND (" + predicate + ")", ids);
        // The same seven documents, selected solely by metadata.
        assertIds("d.id BETWEEN 101 AND 107 AND (" + predicate + ")", ids);
    }

    @Test
    void distinguishesMissingAndEmptyDocumentArrays() throws Exception {
        assertIds("d.tags IS NULL", 109);
        assertIds("d.tags IS NOT NULL AND CARDINALITY(d.tags) = 0", 105);
        assertIds("d.id IN (105,109) AND NOT array_contains(d.tags,'city')", 105);
        assertIds("d.id IN (105,109) AND NOT (CARDINALITY(d.tags) > 0)", 105);
        for (String predicate : List.of("NOT array_contains_any(d.tags,q.topics)",
                "array_contains_all(d.tags,q.topics)")) {
            // Request 2 supplies [], request 6 supplies NULL.
            assertRows("SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE "
                    + "WHERE q.rid IN (2,6) AND d.id IN (105,109) AND " + predicate
                    + " ORDER BY d.id LIMIT 2", new Object[]{2, 105L});
        }
    }

    @Test
    void computedFiltersPreserveTextScoreAndApplyBeforeTopK() throws Exception {
        var expected = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var hits = query("SELECT d.id, text_match(q.words,d.title)" + FROM
                + "text_match(q.words,d.title) > 0 AND LOWER(d.lang) = q.lang AND d.price + 1 > 200 "
                + "ORDER BY d.id DESC LIMIT 2");
        assertEquals(List.of(107L, 104L), hits.stream().map(row -> row[0]).toList());
        for (var hit : hits) assertEquals(expected.get(hit[0]), (Double) hit[1], 1e-6);
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource(delimiter = '|', textBlock = """
            JOIN docs d ON TRUE | LIMIT 2
            JOIN docs d ON 1=1  | LIMIT 2 OFFSET 0
            CROSS JOIN docs d   | FETCH FIRST 2 ROWS ONLY
            , docs d            | LIMIT 2
            """)
    void supportsJoinAndLimitFormsWithAndWithoutText(String join, String limit) throws Exception {
        String from = "SELECT q.rid, d.id FROM batch q " + join + " WHERE q.rid IN (1,5) AND ";
        String order = " ORDER BY d.published DESC NULLS LAST, d.id " + limit;
        assertRows(from + MATCH + order, new Object[]{1, 107L}, new Object[]{1, 102L},
                new Object[]{5, 102L}, new Object[]{5, 104L});
        // 108 does not match either keyword. Field-only lookup must still return it.
        assertRows(from + "d.lang = q.lang AND d.active AND NOT array_contains(q.seen,d.id)" + order,
                new Object[]{1, 108L}, new Object[]{1, 104L}, new Object[]{5, 108L}, new Object[]{5, 102L});
    }

    @Test
    void retrievesLatestDocumentsWithoutAnyPredicateOrWithOnlyLocalFilters() throws Exception {
        assertRows("""
                SELECT q.rid, d.id, d.title FROM requests q JOIN docs d ON TRUE
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2
                """, new Object[]{1, 108L, "latest news"}, new Object[]{1, 109L, "无线耳机"});
        assertRows("""
                SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE
                WHERE q.rid IN (3,4)
                ORDER BY d.published DESC NULLS FIRST, d.id LIMIT 2
                """, new Object[]{3, 106L}, new Object[]{3, 108L}, new Object[]{4, 106L}, new Object[]{4, 108L});
        assertRows("""
                SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE
                WHERE q.rid IN (1,4,6) AND d.lang = q.lang
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2
                """, new Object[]{1, 108L}, new Object[]{1, 107L}, new Object[]{4, 103L});
        assertRows("SELECT d.id" + FROM + "d.category = 99 ORDER BY d.id LIMIT 2");
        assertRows("SELECT d.id FROM empty_requests q JOIN docs d ON TRUE ORDER BY d.id LIMIT 2");
    }

    @Test
    void searchesLiteralAndSingleRowInputs() throws Exception {
        assertRows("""
                SELECT d.id, d.title FROM (SELECT '无线耳机' AS words) q JOIN docs d ON TRUE
                WHERE text_match_phrase(q.words,d.title,d.body) > 0
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 5
                """, new Object[]{109L, "无线耳机"});
        assertRows("""
                SELECT d.id FROM (SELECT 1 AS rid) q JOIN docs d ON TRUE
                WHERE text_match('red fox',d.title) > 0 AND d.id = 101
                ORDER BY text_match('red fox',d.title) DESC LIMIT 1
                """, new Object[]{101L});
    }

    @Test
    void filtersOnRequestScoreBeforeTakingLatestHits() throws Exception {
        String sql = """
                SELECT q.rid, d.id, text_match(q.words,d.title) AS relevance
                FROM thresholds q JOIN docs d ON TRUE
                WHERE text_match(q.words,d.title,d.body) > 0
                  AND text_match(q.words,d.title) >= q.min_score
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 3
                """;
        var red = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var blue = nativeScores(Map.of("match", Map.of("title", "blue")));
        var hits = query(sql);
        // Body-only 102 scores zero on the title. A positive threshold must
        // replace it with 104 before LIMIT. NULL and impossible cutoffs yield no rows.
        assertEquals(List.of(List.of(1, 107L), List.of(1, 102L), List.of(1, 105L),
                        List.of(3, 107L), List.of(3, 105L), List.of(3, 104L), List.of(5, 102L)),
                hits.stream().map(r -> List.of(r[0], r[1])).toList());
        for (var hit : hits) {
            var scores = (Integer) hit[0] == 5 ? blue : red;
            assertEquals(scores.getOrDefault((Long) hit[1], 0d), (Double) hit[2], 1e-6);
        }
        var stricter = query(sql.replace("ORDER BY", "AND text_match(q.words,d.title) >= 0.001 ORDER BY"));
        assertEquals(List.of(107L, 105L, 104L, 107L, 105L, 104L, 102L),
                stricter.stream().map(r -> r[1]).toList());
    }

    @Test
    void comparesScoreWithAnIntegerRequestColumn() throws Exception {
        var scores = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var expected = scores.keySet().stream().filter(id -> scores.get(id) >= 1d).sorted().toList();
        var hits = query("SELECT d.id" + FROM + MATCH
                + " AND text_match(q.words,d.title) >= q.rid ORDER BY d.id LIMIT 10");
        assertEquals(expected, hits.stream().map(hit -> hit[0]).toList());
    }

    @Test
    void combinesMetadataExclusionsAndMultipleScoresBeforeRanking() throws Exception {
        var hits = query("""
                SELECT q.rid, d.id, text_match(q.words,d.title) AS title_score,
                       text_match(q.words,d.body) AS body_score,
                       text_match(q.words,d.title,d.body) AS relevance
                FROM requests q JOIN docs d ON TRUE
                WHERE text_match(q.words,d.title,d.body) > 0 AND d.active AND d.lang = q.lang
                  AND d.category IN (7,9) AND d.published >= q.since_ms
                  AND NOT array_contains(q.seen,d.id)
                  AND text_match(q.words,d.title,d.body) >= 0.001
                ORDER BY relevance DESC, d.published DESC NULLS LAST, d.id ASC LIMIT 10
                """);
        assertEquals(1, hits.size());
        var hit = hits.getFirst();
        assertEquals(1, hit[0]);
        assertEquals(104L, hit[1]);
        double score = nativeScores(Map.of("match", Map.of("title", "red fox"))).get(104L);
        assertEquals(score, (Double) hit[2], 1e-6);
        assertEquals(0d, (Double) hit[3], 1e-6);
        assertEquals(score, (Double) hit[4], 1e-6);
    }

    @Test
    void filtersTwoScoresAndRanksByTheSecondBeforeApplyingLimit() throws Exception {
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var bodies = nativeScores(Map.of("match", Map.of("body", "red fox")));
        var expected = titles.keySet().stream().filter(bodies::containsKey)
                .sorted(Comparator.<Long>comparingDouble(bodies::get).reversed()
                        .thenComparingLong(Long::longValue))
                .toList();
        assertEquals(2, expected.size());
        var sql = """
                SELECT d.id, text_match(q.words,d.title) AS title_score, text_match(q.words,d.body) AS body_score
                FROM requests q JOIN docs d ON TRUE
                WHERE text_match(q.words,d.title,d.body) > 0
                  AND text_match(q.words,d.title) >= 0.001
                  AND text_match(q.words,d.body) >= 0.001
                ORDER BY body_score DESC, d.id
                """;
        var rows = query(sql + " LIMIT 2");
        assertEquals(expected, rows.stream().map(row -> (Long) row[0]).toList());
        for (var row : rows) {
            assertEquals(titles.get(row[0]), (Double) row[1], 1e-6);
            assertEquals(bodies.get(row[0]), (Double) row[2], 1e-6);
        }
        assertEquals(expected.getFirst(), query(sql + " LIMIT 1").getFirst()[0]);
    }

    @Test
    void ranksByAnUnprojectedScoreWhileFilteringAnother() throws Exception {
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var bodies = nativeScores(Map.of("match", Map.of("body", "red fox")));
        var expected = titles.keySet().stream()
                .sorted(Comparator.<Long>comparingDouble(id -> bodies.getOrDefault(id, 0d)).reversed()
                        .thenComparingLong(Long::longValue))
                .limit(3).toList();
        var rows = query("""
                SELECT d.id FROM requests q JOIN docs d ON TRUE
                WHERE text_match(q.words,d.title,d.body) > 0 AND text_match(q.words,d.title) >= 0.001
                ORDER BY text_match(q.words,d.body) DESC, d.id LIMIT 3
                """);
        assertEquals(expected, rows.stream().map(row -> (Long) row[0]).toList());
    }

    @Test
    void breaksPublicationTiesByRelevanceThenId() throws Exception {
        // 105 and 102 share timestamp 500. Only 105 matches the title.
        assertRows("SELECT d.id" + FROM + MATCH
                        + " ORDER BY d.published DESC NULLS LAST, text_match(q.words,d.title) DESC, d.id LIMIT 3",
                new Object[]{107L}, new Object[]{105L}, new Object[]{102L});
    }

    @Test
    void combinesFullTextPredicatesAndKeepsOrBranchesGrouped() throws Exception {
        assertIds("text_match('red',d.title) > 0 AND text_match('fox',d.body) > 0", 103, 105);
        assertIds("(text_match('red',d.title) > 0 AND d.category = 7) OR "
                + "(text_match('blue',d.body) > 0 AND d.category = 9)", 101, 103, 104, 105);
        assertIds("text_match('fox',d.title) > 0 AND NOT (text_match('red',d.body) > 0)", 101, 104, 106);
        // Calcite can fold NOT IN with NULL to an empty result before lookup.
        var empty = compile("SELECT d.id" + FROM + MATCH + " AND d.lang NOT IN ('fr', NULL) ORDER BY d.id LIMIT 20");
        assertTrue(execute(empty).isEmpty());
        assertIds(MATCH + " AND d.id = 108");
        assertRows("SELECT q.rid,d.id FROM batch q JOIN docs d ON TRUE WHERE q.rid IN (3, 4)"
                        + " AND (" + MATCH + " OR text_match('whale',d.title) > 0) ORDER BY d.id LIMIT 1",
                new Object[]{3, 102L}, new Object[]{4, 102L});
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "CARDINALITY(q.category_ids) = 0 OR array_contains(q.category_ids, d.category)",
            "array_contains(q.category_ids, d.category) OR 0 = CARDINALITY(q.category_ids)"
    })
    void filtersSelectedCategoriesBeforeTextTopK(String predicate) throws Exception {
        // Requests 4 (NULL) and 5 ([999]) have no hits. Request 6 repeats category 7.
        assertRows("""
                SELECT q.rid, d.id FROM product_requests q JOIN docs d ON TRUE
                WHERE q.rid <= 6 AND text_match('red fox', d.title, d.body) > 0 AND (%s)
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2
                """.formatted(predicate),
                new Object[]{1L, 105L}, new Object[]{1L, 103L},
                new Object[]{2L, 102L}, new Object[]{2L, 105L},
                new Object[]{3L, 107L}, new Object[]{3L, 102L},
                new Object[]{6L, 102L}, new Object[]{6L, 105L});
    }

    @Test
    void sharesComputedKeywordsBetweenMatchingAndScoring() throws Exception {
        var hits = query("""
                SELECT q.rid, d.id, text_match(LOWER(TRIM(q.words)), d.title, d.body) AS relevance
                FROM search_inputs q JOIN docs d ON TRUE
                WHERE text_match(LOWER(TRIM(q.words)), d.title, d.body) > 0
                  AND (q.category_id = 0 OR d.category = CAST(q.category_id AS INT))
                  AND (q.min_price <= 0 OR d.price >= (q.min_price + 10) * 2)
                  AND d.published >= q.now_ms - q.days * 86400000
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2
                """);
        assertEquals(List.of(List.of(1L, 107L), List.of(1L, 102L), List.of(2L, 103L),
                        List.of(3L, 102L), List.of(3L, 104L), List.of(4L, 107L), List.of(4L, 104L),
                        List.of(5L, 107L), List.of(5L, 102L)),
                hits.stream().map(row -> List.of(row[0], row[1])).toList());
        var fields = List.of("title", "body");
        var redFox = nativeScores(Map.of("multi_match", Map.of("query", "red fox", "fields", fields)));
        var blue = nativeScores(Map.of("multi_match", Map.of("query", "blue", "fields", fields)));
        for (var hit : hits) {
            var scores = hit[0].equals(3L) ? blue : redFox;
            String message = "request " + hit[0] + ", document " + hit[1];
            assertTrue(scores.containsKey(hit[1]), message);
            assertEquals(scores.get(hit[1]), (Double) hit[2], 1e-6, message);
        }
    }

    @Test
    void computesStringGuardsAndPatternsFromRequests() throws Exception {
        assertRows("""
                SELECT q.rid, d.id FROM search_inputs q JOIN docs d ON TRUE
                WHERE q.lang = '' OR d.lang LIKE '%' || LOWER(TRIM(q.lang)) || '%'
                ORDER BY d.id DESC LIMIT 1
                """, new Object[]{1L, 109L}, new Object[]{2L, 108L}, new Object[]{3L, 103L},
                new Object[]{4L, 108L}, new Object[]{5L, 103L});
    }

    @Test
    void combinesCategoryAndPriceBoundsIndependently() throws Exception {
        // Request 9 excludes 106 by price and 107 by active status.
        assertRows("""
                SELECT q.rid, d.id FROM product_requests q JOIN docs d ON TRUE
                WHERE q.rid IN (3,7,8,9,10,11,12) AND text_match('red fox', d.title, d.body) > 0 AND d.active
                  AND (CARDINALITY(q.category_ids) = 0 OR array_contains(q.category_ids, d.category))
                  AND (q.min_price IS NULL OR d.price >= q.min_price)
                  AND (q.max_price IS NULL OR d.price <= q.max_price)
                ORDER BY d.id LIMIT 10
                """,
                new Object[]{3L, 101L}, new Object[]{3L, 102L}, new Object[]{3L, 104L}, new Object[]{3L, 106L},
                new Object[]{7L, 106L},
                new Object[]{8L, 101L}, new Object[]{8L, 102L}, new Object[]{8L, 104L},
                new Object[]{10L, 102L}, new Object[]{10L, 106L},
                new Object[]{11L, 102L}, new Object[]{11L, 104L},
                new Object[]{12L, 104L});
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            q.enabled OR d.category = 7                          | 109 | 108 | 108
            NOT q.enabled OR d.category = 7                      | 108 | 109 | 108
            d.category = 7 OR q.enabled IS NOT NULL              | 109 | 109 | 108
            (q.enabled AND d.category = 7) OR d.category = 8     | 108 | 107 | 107
            """)
    void evaluatesTextGuardsForTrueFalseAndNull(String predicate, long on, long off, long unknown) throws Exception {
        // Without text_match a true guard can remove the entire remote filter.
        assertRows("""
                SELECT q.rid, d.id FROM product_requests q JOIN docs d ON TRUE
                WHERE q.rid <= 3 AND (%s) ORDER BY d.id DESC LIMIT 1
                """.formatted(predicate), new Object[]{1L, on}, new Object[]{2L, off}, new Object[]{3L, unknown});
    }

    @Test
    void optionalLanguageExcludesHigherRankedDocumentsOnlyWhenPresent() throws Exception {
        assertRows("""
                SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE
                WHERE q.rid IN (1,4,6) AND (q.lang IS NULL OR d.lang = q.lang)
                ORDER BY d.id DESC LIMIT 1
                """, new Object[]{1, 108L}, new Object[]{4, 103L}, new Object[]{6, 109L});
    }

    @Test
    void resolvesOptionalFiltersPerRequestBeforeTopK() throws Exception {
        String sql = """
                SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE
                WHERE text_match(q.words, d.title, d.body) > 0
                  AND (CARDINALITY(q.seen) = 0 OR array_contains(q.seen, d.id))
                  AND (q.lang IS NULL OR d.lang = q.lang)
                ORDER BY d.published DESC NULLS LAST, d.id LIMIT 2
                """;
        // Request 1 restricts the results to 102, 5 has an empty list and 6 has a NULL list.
        assertRows(sql, new Object[]{1, 102L}, new Object[]{5, 102L}, new Object[]{5, 104L});
        assertRows(sql.replace("CARDINALITY", "q.seen IS NULL OR CARDINALITY"),
                new Object[]{1, 102L}, new Object[]{5, 102L}, new Object[]{5, 104L},
                new Object[]{6, 102L}, new Object[]{6, 105L});
    }

    @Test
    void filtersBeforeTopKAndResolvesLeftValuesForEachRequest() throws Exception {
        String sql = "SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE WHERE " + MATCH
                + " AND d.lang = q.lang AND d.published >= q.since_ms AND NOT array_contains(q.seen,d.id)"
                + " ORDER BY d.published DESC, d.id LIMIT 2";
        assertRows(sql, new Object[]{1, 107L}, new Object[]{1, 104L},
                new Object[]{5, 102L}, new Object[]{5, 104L});
        assertRows(sql.replace("WHERE ", "WHERE q.rid = 5 AND "), new Object[]{5, 102L}, new Object[]{5, 104L});
        assertRows(sql.replace("WHERE ", "WHERE array_contains_any(d.tags,q.topics) AND "),
                new Object[]{5, 104L});
        // NULL lang and seen yield UNKNOWN, but the independent OR branch can still match.
        assertRows("SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE WHERE q.rid = 6 AND " + MATCH
                        + " AND (d.lang = q.lang OR array_contains(q.seen, d.id) OR d.id = 103) ORDER BY d.id LIMIT 2",
                new Object[]{6, 103L});
    }

    @Test
    void ordersMissingValuesAndBreaksTiesOnAHiddenColumn() throws Exception {
        assertRows("SELECT d.id" + FROM + MATCH + " ORDER BY d.published DESC NULLS FIRST, d.id DESC LIMIT 4",
                new Object[]{106L}, new Object[]{107L}, new Object[]{105L}, new Object[]{102L});
        assertRows("SELECT d.id" + FROM + MATCH + " ORDER BY d.published ASC NULLS LAST, d.id LIMIT 3",
                new Object[]{101L}, new Object[]{103L}, new Object[]{104L});
    }

    @Test
    void readsByPrimaryKeyAndPreservesMissingAndDuplicateKeysInLeftJoin() throws Exception {
        assertKeyRows("SELECT d.title,d.tags,d.active,d.published FROM docs d WHERE d.id = 101",
                new Object[]{"red fox", List.of("forest", "canine"), true, 100L});
        assertEquals("red fox", table.getCachedByPrimaryKey(Set.of(101L)).get(101L).getFirst()[1]);
        assertKeyRows("SELECT d.id FROM docs d WHERE d.id = 999");
        assertKeyRows("SELECT q.rid, d.id, d.lang FROM batch q LEFT JOIN docs d ON q.lookup_id = d.id ORDER BY q.rid",
                new Object[]{1, 101L, "en"}, new Object[]{2, null, null}, new Object[]{3, null, null},
                new Object[]{4, 101L, "en"}, new Object[]{5, 104L, "en"}, new Object[]{6, 105L, null});
        assertKeyRows("SELECT q.rid, d.id FROM batch q JOIN docs d ON q.lookup_id = d.id ORDER BY q.rid",
                new Object[]{1, 101L}, new Object[]{4, 101L}, new Object[]{5, 104L}, new Object[]{6, 105L});
    }

    @Test
    void sortsByTimeWhileReturningScoresAndApplyingMinimumBeforeLimit() throws Exception {
        String sql = "SELECT d.id, text_match(q.words,d.title) AS relevance" + FROM + MATCH;
        String order = " ORDER BY d.published DESC NULLS LAST, d.id LIMIT 3";
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var rows = query(sql + order);
        assertEquals(List.of(107L, 102L, 105L), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(titles.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
        }
        // 102 matches only the body. A positive title threshold removes it before LIMIT.
        var filtered = query(sql + " AND text_match(q.words,d.title) >= 0.001" + order);
        assertEquals(List.of(107L, 105L, 104L), filtered.stream().map(row -> row[0]).toList());
        assertRows(sql + " AND text_match(q.words,d.title) >= 999" + order);
        assertRows(sql + " AND text_match(q.words,d.title) >= 999 AND text_match(q.words,d.title) >= 0" + order);
    }

    @Test
    void scoresPhraseAndAllTermsAndSupportsHiddenRanking() throws Exception {
        var phrase = nativeScores(Map.of("match_phrase", Map.of("body", "red fox")));
        var all = nativeScores(Map.of("match", Map.of("title", Map.of("query", "red fox", "operator", "and"))));
        var rows = query("SELECT d.id, text_match_phrase(q.words,d.body), text_match_all(q.words,d.title)" + FROM
                + "text_match_phrase(q.words,d.body) > 0 OR text_match_all(q.words,d.title) > 0 ORDER BY d.id LIMIT 10");
        assertEquals(List.of(101L, 102L, 103L, 104L), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(phrase.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
            assertEquals(all.getOrDefault(row[0], 0d), (Double) row[2], 1e-6);
        }
        assertRows("SELECT d.id" + FROM + MATCH + " ORDER BY text_match(q.words,d.title) ASC, d.id LIMIT 1",
                new Object[]{102L});
    }

    @Test
    void scoresMultipleModesOnTheSameFieldWithoutFilteringOutMisses() throws Exception {
        var rows = query("""
                SELECT d.id, text_match(q.words,d.title), text_match_all(q.words,d.title),
                       text_match_phrase(q.words,d.title)
                FROM requests q JOIN docs d ON TRUE
                ORDER BY d.id LIMIT 5
                """);
        var any = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var all = nativeScores(Map.of("match", Map.of("title", Map.of("query", "red fox", "operator", "and"))));
        var phrase = nativeScores(Map.of("match_phrase", Map.of("title", "red fox")));
        assertEquals(List.of(101L, 102L, 103L, 104L, 105L), rows.stream().map(row -> row[0]).toList());
        for (var row : rows) {
            assertEquals(any.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
            assertEquals(all.getOrDefault(row[0], 0d), (Double) row[2], 1e-6);
            assertEquals(phrase.getOrDefault(row[0], 0d), (Double) row[3], 1e-6);
        }
    }

    @Test
    void ranksWithoutAMatchPredicateAndReturnsZeroForEmptyTerms() throws Exception {
        assertRows("SELECT d.id" + FROM + "d.active ORDER BY text_match_phrase(q.words,d.title) DESC, d.id LIMIT 2",
                new Object[]{101L}, new Object[]{102L});
        assertRows("""
                SELECT q.rid, d.id, text_match(q.words, d.title)
                FROM batch q JOIN docs d ON TRUE
                WHERE q.rid IN (3, 4) AND d.id = 101
                ORDER BY d.id LIMIT 1
                """, new Object[]{3, 101L, 0d}, new Object[]{4, 101L, 0d});
        assertIds("text_match_phrase(q.words, d.title) > 0 OR d.id = 108", 101, 108);
        assertIds("text_match(q.words, d.title) = 0", 102, 108, 109);
    }

    @Test
    void shortCircuitsOptionalArrayFiltersPerRowWhenProjectingScores() throws Exception {
        // Only 104 has the river tag. Request 6 must skip the array containing its NULL language.
        var rows = query("""
                SELECT q.rid, d.id, text_match(q.words, d.title) AS ts
                FROM batch q JOIN docs d ON TRUE
                WHERE q.rid IN (1, 6) AND text_match(q.words, d.title) > 0
                  AND (q.lang IS NULL OR array_contains_any(d.tags, ARRAY[q.lang, 'river']))
                ORDER BY d.id LIMIT 2
                """);
        assertEquals(List.of(List.of(1, 104L), List.of(6, 101L), List.of(6, 103L)),
                rows.stream().map(row -> List.of(row[0], row[1])).toList());
        for (var row : rows) assertTrue((Double) row[2] > 0);
    }

    @Test
    void projectsScoresIndependentlyOfSkippedBranches() throws Exception {
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var rows = query("""
                SELECT d.id, text_match(q.words, d.title) AS ts
                FROM requests q JOIN docs d ON TRUE
                WHERE (q.rid = 2 AND text_match(q.words, d.title) > 0)
                   OR text_match_phrase(q.words, d.body) > 0
                ORDER BY d.id LIMIT 10
                """);
        assertEquals(List.of(102L, 103L), rows.stream().map(row -> row[0]).toList());
        assertEquals(0d, (Double) rows.get(0)[1], 1e-6);
        assertEquals(titles.get(103L), (Double) rows.get(1)[1], 1e-6);
    }

    @Test
    void ranksBySingleFieldAndReusesScoreInExpressions() throws Exception {
        var expected = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var rows = query("SELECT d.id, text_match(q.words,d.title) AS s, text_match(q.words,d.title) * 2"
                + FROM + "text_match(q.words,d.title) > 0 ORDER BY s DESC, d.id LIMIT 3");
        var top = expected.keySet().stream().sorted(Comparator.<Long>comparingDouble(expected::get)
                .reversed().thenComparingLong(Long::longValue)).limit(3).toList();
        assertEquals(top, rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(expected.get(row[0]), (Double) row[1], 1e-6);
            assertEquals(expected.get(row[0]) * 2, (Double) row[2], 1e-6);
        }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            d.active ORDER BY q.rid LIMIT 2 | Order text results by
            d.active ORDER BY d.id LIMIT 2 OFFSET 1 | only supports OFFSET 0
            text_match(q.words,d.title,d.body) > 0 ORDER BY text_match(q.words,d.title) DESC, text_match(q.words,d.body) DESC LIMIT 2 | only one text match score
            text_match(q.words,d.title) > 0 ORDER BY text_match(q.words,d.title) * 2 DESC LIMIT 2 | Order text results by
            text_match(q.words,d.title) > 0.2 ORDER BY d.id LIMIT 2 | top-level AND condition
            text_match(q.words,d.title) <= 1 ORDER BY d.id LIMIT 2 | top-level AND condition
            text_match(q.words,d.title) >= d.category ORDER BY d.id LIMIT 2 | numeric request
            (d.active OR text_match(q.words,d.title) >= 1) ORDER BY d.id LIMIT 2 | top-level AND condition
            q.lang IS NULL OR SUBSTRING(d.lang FROM 1 FOR 1) = 'f' ORDER BY d.id LIMIT 2 | Unsupported OpenSearch
            text_match(q.words,d.title) > 0 ORDER BY q.rid LIMIT 2 | Order text results by
            text_match(q.words,d.title) > 0 ORDER BY d.id LIMIT 2 OFFSET 1 | only supports OFFSET 0
            text_match(q.words,d.title) > 0 LIMIT 2 | requires ORDER BY
            text_match(q.words,d.title) >= -1 ORDER BY d.id LIMIT 2 | finite non-negative
            text_match(q.words,d.title) > 0 AND CHAR_LENGTH(SUBSTRING(d.title FROM 2)) > 1 ORDER BY d.id LIMIT 2 | Unsupported OpenSearch
            """)
    void rejectsUnsupportedQueriesDuringPlanning(String clause, String message) {
        var error = assertThrows(RuntimeException.class, () -> compile("SELECT d.id" + FROM + clause));
        Throwable cause = error;
        while (cause.getCause() != null) cause = cause.getCause();
        assertInstanceOf(IllegalArgumentException.class, cause);
        assertTrue(cause.getMessage().contains(message), cause.getMessage());
    }

    @Test
    void distinguishesDifferentQueriesOnTheSameField() throws Exception {
        var red = nativeScores(Map.of("match", Map.of("title", "red")));
        var blue = nativeScores(Map.of("match", Map.of("title", "blue")));
        var rows = query("SELECT d.id, text_match('red',d.title), text_match('blue',d.title)" + FROM
                + "text_match('red',d.title) > 0 OR text_match('blue',d.title) > 0 ORDER BY d.id LIMIT 10");
        assertEquals(List.of(101L, 102L, 103L, 104L, 105L, 107L), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(red.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
            assertEquals(blue.getOrDefault(row[0], 0d), (Double) row[2], 1e-6);
        }
    }

    @ParameterizedTest
    @CsvSource({"text_match_all, and", "text_match_phrase, phrase"})
    void scoresWithTheSelectedMultiFieldMode(String function, String mode) throws Exception {
        var multi = Map.of("query", "red fox", "fields", List.of("title", "body"),
                mode.equals("phrase") ? "type" : "operator", mode);
        var scores = nativeScores(Map.of("multi_match", multi));
        String score = function + "(q.words,d.title,d.body)";
        var rows = query("SELECT d.id, " + score + FROM + score + " > 0 ORDER BY d.id LIMIT 10");
        assertEquals(scores.keySet().stream().sorted().toList(), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(scores.get(row[0]), (Double) row[1], 1e-6);
        }
    }

    @Test
    void breaksEqualScoresByPublicationTime() throws Exception {
        // Both titles contain the same two terms in opposite order.
        assertRows("SELECT d.id" + FROM + "text_match_all(q.words,d.title) > 0 AND d.lang = q.lang"
                        + " ORDER BY text_match_all(q.words,d.title) DESC, d.published DESC LIMIT 2",
                new Object[]{104L}, new Object[]{101L});
    }

    @Test
    void rejectsUnboundedAndUnsupportedJoinForms() {
        for (String sql : List.of("SELECT d.id" + FROM + MATCH + " ORDER BY d.id",
                "SELECT d.id" + FROM + "d.active ORDER BY d.id",
                "SELECT d.id FROM requests q LEFT JOIN docs d ON TRUE WHERE " + MATCH + " ORDER BY d.id LIMIT 2",
                "SELECT d.id FROM requests q JOIN docs d ON " + MATCH + " ORDER BY d.id LIMIT 2")) {
            assertThrows(RelOptPlanner.CannotPlanException.class, () -> compile(sql), sql);
        }
    }

    @Test
    void rejectsSingleTableScansWithoutAKey() throws Exception {
        for (String predicate : List.of("text_match('red fox',d.title) > 0", "d.category = 7")) {
            new SqlTestCase("SELECT d.id FROM docs d WHERE " + predicate + " ORDER BY d.id LIMIT 2")
                    .setExpectedRootCause(new UnsupportedOperationException("OpenSearch requires")).test(root);
        }
    }

    @Test
    void handlesZeroLimitAndRejectsCommaPagination() throws Exception {
        long searches = searchCount();
        for (String predicate : List.of(MATCH, "d.active")) {
            String sql = "SELECT d.id" + FROM + predicate + " ORDER BY d.id LIMIT 0";
            assertTrue(execute(compile(sql)).isEmpty());
            new SqlTestCase(sql + ",2").setExpectedRootCause(new CalciteException("LIMIT start, count", null))
                    .test(root);
        }
        assertEquals(searches, searchCount());
    }

    @Test
    void requiresAQueryAndAtLeastOneStringField() {
        String order = " ORDER BY d.id LIMIT 1";
        assertThrows(CalciteContextException.class, () -> compile("SELECT d.id" + FROM + "text_match(q.words) > 0" + order));
        assertThrows(CalciteContextException.class, () -> compile("SELECT text_match(q.words)" + FROM + MATCH + order));
        assertThrows(CalciteContextException.class, () -> compile("SELECT d.id" + FROM
                + "text_match(q.words,d.title,d.category) > 0" + order));
    }
}
