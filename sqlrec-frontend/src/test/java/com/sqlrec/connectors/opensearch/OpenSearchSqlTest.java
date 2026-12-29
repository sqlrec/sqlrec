package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import com.sqlrec.utils.TableFactoryUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
@Timeout(60)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OpenSearchSqlTest {
    private static final String URL = System.getenv().getOrDefault("SQLREC_TEST_OPENSEARCH_URL",
            "http://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":"
                    + System.getenv().getOrDefault("OPENSEARCH_HTTP_PORT", "30026")).replaceFirst("/+$", "");
    private static final String MATCH = "text_match(q.words, d.title, d.body)";
    private static final String FROM = " FROM requests q JOIN docs d ON TRUE WHERE ";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newHttpClient();
    private final String index = "sqlrec_search_" + UUID.randomUUID();
    private final CalciteSchema root = CalciteSchema.createRootSchema(false);
    private OpenSearchCalciteTable table;
    private boolean created;

    @BeforeAll
    void setup() throws Exception {
        // One shard gives all documents the same term statistics for score comparisons.
        request("PUT", "", """
                {"settings":{"number_of_shards":1,"number_of_replicas":0},
                 "mappings":{"properties":{
                   "id":{"type":"long"}, "title":{"type":"text"}, "body":{"type":"text"},
                   "lang":{"type":"keyword"}, "category":{"type":"integer"}, "tags":{"type":"keyword"},
                   "published":{"type":"long"}, "active":{"type":"boolean"}
                 }}}
                """);
        created = true;
        StringBuilder bulk = new StringBuilder();
        String documents = """
                {"id":101,"title":"red fox","body":"quiet forest","lang":"en","category":7,"tags":["forest","canine"],"published":100,"active":true}
                {"id":102,"title":"blue whale","body":"red fox","lang":"en","category":9,"tags":["ocean","mammal"],"published":500,"active":true}
                {"id":103,"title":"red agile fox","body":"red fox jumps","lang":"fr","category":7,"tags":["forest","active"],"published":300,"active":false}
                {"id":104,"title":"fox red","body":"blue river","lang":"en","category":9,"tags":["river"],"published":400,"active":true}
                {"id":105,"title":"red panda","body":"fox cub","category":7,"tags":[],"published":500,"active":false}
                {"id":106,"title":"sleeping fox","body":"quiet meadow","lang":"en","category":8,"tags":["forest"],"active":true}
                {"id":107,"title":"red bicycle","body":"city commute","lang":"en","category":8,"tags":["city"],"published":600,"active":false}
                {"id":108,"title":"latest news","body":"city park","lang":"en","category":7,"tags":["city"],"published":900,"active":true}
                {"id":109,"title":"无线耳机","body":"蓝牙耳机","lang":"zh","category":9,"tags":["科技"],"published":800,"active":true}
                """;
        for (String doc : documents.lines().toList()) {
            bulk.append(JSON.writeValueAsString(Map.of("index", Map.of("_id", JSON.readTree(doc).get("id").asText()))))
                    .append('\n').append(doc).append('\n');
        }
        JsonNode result = request("POST", "/_bulk?refresh=true", bulk.toString());
        assertFalse(result.path("errors").asBoolean(true), result::toString);

        var db = root.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        var columns = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("title", "STRING"),
                new FieldSchema("body", "STRING"), new FieldSchema("lang", "STRING"),
                new FieldSchema("category", "INT"), new FieldSchema("tags", "ARRAY<STRING>"),
                new FieldSchema("published", "BIGINT"), new FieldSchema("active", "BOOLEAN"));
        var factory = TableFactoryUtils.getTableFactory("opensearch");
        assertNotNull(factory, "ConnectorTableFactory SPI registration");
        table = (OpenSearchCalciteTable) factory.createTable(new ConnectorTableMetadata(
                Consts.DEFAULT_SCHEMA_NAME, "docs", Map.of("url", URL, "index", index, "max-cache-size", "100"),
                columns, List.of("id")));
        table.setTableName("docs");
        db.add("docs", table);
        for (String name : List.of("text_match", "text_match_all", "text_match_phrase", "text_score",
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
    }

    @AfterAll
    void deleteIndex() throws Exception {
        if (created) request("DELETE", "", "");
    }

    private JsonNode request(String method, String path, String body) throws Exception {
        var req = HttpRequest.newBuilder(URI.create(URL + "/" + index + path))
                .timeout(Duration.ofSeconds(15)).header("Content-Type", "application/json")
                .method(method, body.isEmpty() ? HttpRequest.BodyPublishers.noBody() :
                        HttpRequest.BodyPublishers.ofString(body)).build();
        var response = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response::body);
        return JSON.readTree(response.body());
    }

    private BindableInterface compile(String sql) throws Exception {
        return new CompileManager().compileSql(SqlRecSqlParser.parse(sql), root, Consts.DEFAULT_SCHEMA_NAME, sql);
    }

    private List<Object[]> query(String sql) throws Exception {
        var plan = compile(sql);
        if (sql.contains("text_match")) {
            assertTrue(plan.getPhysicalPlan().contains("SqlrecEnumerableTextLookupJoin"), plan::getPhysicalPlan);
        }
        var context = new ExecuteContextImpl(root);
        context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
        return plan.bind(context).toList();
    }

    private void assertRows(String sql, Object[]... expected) throws Exception {
        var rows = query(sql);
        assertEquals(expected.length, rows.size(), () -> sql + " => " + Arrays.deepToString(rows.toArray()));
        for (int i = 0; i < expected.length; i++) assertArrayEquals(expected[i], rows.get(i), sql);
    }

    private void assertIds(String condition, long... expected) throws Exception {
        String sql = "SELECT d.id" + FROM + condition + " ORDER BY d.id LIMIT 20";
        assertEquals(Arrays.stream(expected).boxed().toList(), query(sql).stream().map(row -> row[0]).toList(), sql);
    }

    @Test
    void matchesTermsAllWordsAndPhrasesWithinEachField() throws Exception {
        assertIds("text_match(q.words, d.title)", 101, 103, 104, 105, 106, 107);
        assertIds("text_match_all(q.words, d.title)", 101, 103, 104);
        assertIds("text_match_phrase(q.words, d.title)", 101);
        assertIds(MATCH, 101, 102, 103, 104, 105, 106, 107);
        // 105 has one word in each field. Neither field contains both.
        assertIds("text_match_all(q.words, d.title, d.body)", 101, 102, 103, 104);
        assertIds("text_match_phrase(q.words, d.title, d.body)", 101, 102, 103);
        assertIds("text_match_phrase('无线耳机', d.title)", 109);
        assertIds("text_match('missing', d.title)");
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
        var count = request("GET", "/_stats/search", "").at("/_all/primaries/search/query_total");
        assertTrue(count.isIntegralNumber());
        return count.longValue();
    }

    @Test
    void returnsIndividualAndBestFieldScoresInProjectionOrder() throws Exception {
        var rows = query("SELECT d.id, text_score(q.words,d.body), text_score(q.words,d.title), "
                + "text_score(q.words,d.title,d.body) AS total_score" + FROM + MATCH
                + " ORDER BY total_score DESC, d.id LIMIT 10");
        assertEquals(7, rows.size());
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var bodies = nativeScores(Map.of("match", Map.of("body", "red fox")));
        assertEquals(List.of(101L, 102L, 103L, 104L, 105L, 106L, 107L),
                rows.stream().map(row -> (Long) row[0]).sorted().toList());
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
        for (JsonNode hit : request("POST", "/_search", json).path("hits").path("hits")) {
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
            """)
    void pushesCompletePredicate(String predicate, String expected) throws Exception {
        assertIds(MATCH + " AND (" + predicate + ")",
                Arrays.stream(expected.split(" ")).mapToLong(Long::parseLong).toArray());
    }

    @Test
    void combinesFullTextPredicatesAndKeepsOrBranchesGrouped() throws Exception {
        assertIds("text_match('red',d.title) AND text_match('fox',d.body)", 103, 105);
        assertIds("(text_match('red',d.title) AND d.category = 7) OR "
                + "(text_match('blue',d.body) AND d.category = 9)", 101, 103, 104, 105);
        assertIds("text_match('fox',d.title) AND NOT text_match('red',d.body)", 101, 104, 106);
        // Calcite can fold NOT IN with NULL to an empty result before lookup.
        var empty = compile("SELECT d.id" + FROM + MATCH + " AND d.lang NOT IN ('fr', NULL) ORDER BY d.id LIMIT 20");
        assertTrue(empty.bind(new ExecuteContextImpl(root)).toList().isEmpty());
        assertIds(MATCH + " AND d.id = 108");
        assertRows("SELECT q.rid,d.id FROM batch q JOIN docs d ON TRUE WHERE q.rid IN (3, 4)"
                        + " AND (" + MATCH + " OR text_match('whale',d.title)) ORDER BY d.id LIMIT 1",
                new Object[]{3, 102L}, new Object[]{4, 102L});
    }

    @Test
    void filtersBeforeTopKAndResolvesLeftValuesForEachRequest() throws Exception {
        String sql = "SELECT q.rid, d.id FROM batch q JOIN docs d ON TRUE WHERE " + MATCH
                + " AND d.lang = q.lang AND d.published >= q.since_ms AND NOT array_contains(q.seen,d.id)"
                + " ORDER BY d.published DESC, d.id LIMIT 2";
        assertRows(sql, new Object[]{1, 107L}, new Object[]{1, 104L},
                new Object[]{5, 102L}, new Object[]{5, 104L});
        assertRows(sql.replace("WHERE ", "WHERE q.rid = 5 AND "), new Object[]{5, 102L}, new Object[]{5, 104L});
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
        assertRows("SELECT d.title,d.tags,d.active,d.published FROM docs d WHERE d.id = 101",
                new Object[]{"red fox", List.of("forest", "canine"), true, 100L});
        assertEquals("red fox", table.getCachedByPrimaryKey(Set.of(101L)).get(101L).getFirst()[1]);
        assertRows("SELECT d.id FROM docs d WHERE d.id = 999");
        assertRows("SELECT q.rid, d.id, d.lang FROM batch q LEFT JOIN docs d ON q.lookup_id = d.id ORDER BY q.rid",
                new Object[]{1, 101L, "en"}, new Object[]{2, null, null}, new Object[]{3, null, null},
                new Object[]{4, 101L, "en"}, new Object[]{5, 104L, "en"}, new Object[]{6, 105L, null});
        assertRows("SELECT q.rid, d.id FROM batch q JOIN docs d ON q.lookup_id = d.id ORDER BY q.rid",
                new Object[]{1, 101L}, new Object[]{4, 101L}, new Object[]{5, 104L}, new Object[]{6, 105L});
    }

    @Test
    void sortsByTimeWhileReturningScoresAndApplyingMinimumBeforeLimit() throws Exception {
        String sql = "SELECT d.id, text_score(q.words,d.title) AS relevance" + FROM + MATCH;
        String order = " ORDER BY d.published DESC NULLS LAST, d.id LIMIT 3";
        var titles = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var rows = query(sql + order);
        assertEquals(List.of(107L, 102L, 105L), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(titles.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
        }
        // 102 matches only the body. A positive title threshold removes it before LIMIT.
        var filtered = query(sql + " AND text_score(q.words,d.title) >= 0.001" + order);
        assertEquals(List.of(107L, 105L, 104L), filtered.stream().map(row -> row[0]).toList());
        assertRows(sql + " AND text_score(q.words,d.title) >= 999" + order);
        assertRows(sql + " AND text_score(q.words,d.title) >= 999 AND text_score(q.words,d.title) >= 0" + order);
    }

    @Test
    void bindsScoreToPhraseAndAllTermsAndSupportsHiddenRanking() throws Exception {
        var phrase = nativeScores(Map.of("match_phrase", Map.of("body", "red fox")));
        var all = nativeScores(Map.of("match", Map.of("title", Map.of("query", "red fox", "operator", "and"))));
        var rows = query("SELECT d.id, text_score(q.words,d.body), text_score(q.words,d.title)" + FROM
                + "text_match_phrase(q.words,d.body) OR text_match_all(q.words,d.title) ORDER BY d.id LIMIT 10");
        assertEquals(List.of(101L, 102L, 103L, 104L), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(phrase.getOrDefault(row[0], 0d), (Double) row[1], 1e-6);
            assertEquals(all.getOrDefault(row[0], 0d), (Double) row[2], 1e-6);
        }
        assertRows("SELECT d.id" + FROM + MATCH + " ORDER BY text_score(q.words,d.title) ASC, d.id LIMIT 1",
                new Object[]{102L});
    }

    @Test
    void ranksBySingleFieldAndReusesScoreInExpressions() throws Exception {
        var expected = nativeScores(Map.of("match", Map.of("title", "red fox")));
        var rows = query("SELECT d.id, text_score(q.words,d.title) AS s, text_score(q.words,d.title) * 2"
                + FROM + "text_match(q.words,d.title) ORDER BY s DESC, d.id LIMIT 3");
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
            text_match(q.words,d.title) OR d.active ORDER BY d.id LIMIT 2 | positive text_match
            text_match(q.words,d.title) ORDER BY q.rid LIMIT 2 | Order text results by
            text_match(q.words,d.title) ORDER BY d.id LIMIT 2 OFFSET 1 | no OFFSET
            text_match(q.words,d.title) LIMIT 2 | requires ORDER BY
            text_match(q.words,d.title) ORDER BY text_score(q.words,d.body) LIMIT 2 | No matching WHERE
            text_match(q.words,d.title) ORDER BY text_score('other',d.title) LIMIT 2 | No matching WHERE
            text_match(q.words,d.title) AND text_match_phrase(q.words,d.title) ORDER BY text_score(q.words,d.title) LIMIT 2 | Ambiguous text match
            text_match(q.words,d.title,d.body) AND text_score(q.words,d.title) >= 1 ORDER BY text_score(q.words,d.body) LIMIT 2 | single text_score
            text_match(q.words,d.title) AND text_score(q.words,d.title) >= -1 ORDER BY d.id LIMIT 2 | non-negative constant
            text_match(q.words,d.title) AND char_length(d.lang) > 1 ORDER BY d.id LIMIT 2 | Unsupported OpenSearch
            text_match(q.words,d.title) AND NOT array_contains(d.tags,'city') ORDER BY d.id LIMIT 2 | Unsupported OpenSearch
            text_match(q.words,d.title) AND d.tags IS NULL ORDER BY d.id LIMIT 2 | Unsupported OpenSearch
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
        var rows = query("SELECT d.id, text_score('red',d.title), text_score('blue',d.title)" + FROM
                + "text_match('red',d.title) OR text_match('blue',d.title) ORDER BY d.id LIMIT 10");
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
        var rows = query("SELECT d.id, text_score(q.words,d.title,d.body)" + FROM
                + function + "(q.words,d.title,d.body) ORDER BY d.id LIMIT 10");
        assertEquals(scores.keySet().stream().sorted().toList(), rows.stream().map(row -> row[0]).toList());
        for (Object[] row : rows) {
            assertEquals(scores.get(row[0]), (Double) row[1], 1e-6);
        }
    }

    @Test
    void breaksEqualScoresByPublicationTime() throws Exception {
        // Both titles contain the same two terms in opposite order.
        assertRows("SELECT d.id" + FROM + "text_match_all(q.words,d.title) AND d.lang = q.lang"
                        + " ORDER BY text_score(q.words,d.title) DESC, d.published DESC LIMIT 2",
                new Object[]{104L}, new Object[]{101L});
    }

    @Test
    void rejectsUnboundedTextLookup() {
        assertThrows(RelOptPlanner.CannotPlanException.class,
                () -> compile("SELECT d.id" + FROM + MATCH + " ORDER BY d.id"));
    }

    @Test
    void requiresAQueryAndAtLeastOneStringField() {
        String order = " ORDER BY d.id LIMIT 1";
        assertThrows(CalciteContextException.class, () -> compile("SELECT d.id" + FROM + "text_match(q.words)" + order));
        assertThrows(CalciteContextException.class, () -> compile("SELECT text_score(q.words)" + FROM + MATCH + order));
        assertThrows(CalciteContextException.class, () -> compile("SELECT d.id" + FROM
                + "text_match(q.words,d.title,d.category)" + order));
    }
}
