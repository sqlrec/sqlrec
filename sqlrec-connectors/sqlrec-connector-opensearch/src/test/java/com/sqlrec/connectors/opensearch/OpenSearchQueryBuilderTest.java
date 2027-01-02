package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.TextSearchRequest;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.calcite.sql.fun.SqlStdOperatorTable.*;
import static org.junit.jupiter.api.Assertions.*;

class OpenSearchQueryBuilderTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final List<FieldSchema> fields = List.of(new FieldSchema("brand", "STRING"),
            new FieldSchema("price", "BIGINT"), new FieldSchema("tags", "ARRAY<STRING>"),
            new FieldSchema("discount", "BIGINT"));
    private final JavaTypeFactoryImpl types = new JavaTypeFactoryImpl();
    private final RexBuilder rex = new RexBuilder(types);
    private final RexNode brand = rex.makeInputRef(
            types.createTypeWithNullability(types.createSqlType(SqlTypeName.VARCHAR), true), 0);
    private final RexNode param = rex.makeDynamicParam(brand.getType(), 0);
    private final RexNode price = rex.makeInputRef(types.createSqlType(SqlTypeName.BIGINT), 1);
    private final RexNode tags = rex.makeInputRef(types.createArrayType(brand.getType(), -1), 2);
    private final RexNode discount = rex.makeInputRef(price.getType(), 3);

    private JsonNode filter(RexNode condition, Object value) {
        return body(condition, value).at("/query/bool/filter");
    }

    private JsonNode body(RexNode condition, Object value) {
        if (condition != null) new OpenSearchQueryBuilder(fields, null).validate(condition, List.of(), List.of());
        var bound = new BoundFilter(condition, new Object[]{value});
        var request = new TextSearchRequest(bound, List.of(), List.of(new RelFieldCollation(0)), 10);
        return JSON.valueToTree(new OpenSearchQueryBuilder(fields, bound).build(request));
    }

    private static void assertScript(JsonNode script, String... lines) {
        assertEquals("painless", script.path("lang").asText());
        assertEquals(String.join("\n", lines), script.path("source").asText());
    }

    private RexCall function(String name, RexNode first, RexNode second) {
        var operator = new SqlFunction(name, SqlKind.OTHER_FUNCTION,
                name.startsWith("text_match") ? ReturnTypes.DOUBLE : ReturnTypes.BOOLEAN,
                null, OperandTypes.ANY_ANY, SqlFunctionCategory.USER_DEFINED_FUNCTION);
        return (RexCall) rex.makeCall(operator, first, second);
    }

    private RexNode positive(int index) {
        var score = rex.makeInputRef(types.createSqlType(SqlTypeName.DOUBLE), fields.size() + index);
        return rex.makeCall(GREATER_THAN, score, rex.makeApproxLiteral(BigDecimal.ZERO));
    }

    @Test
    void ordinaryPredicatesStillUseTheIndex() {
        var condition = rex.makeCall(EQUALS, brand, param);
        assertEquals("winter", filter(condition, "winter").at("/term/brand").asText());
        var combined = rex.makeCall(AND, condition, rex.makeCall(EQUALS, rex.makeCall(LOWER, brand), param));
        var clauses = filter(combined, "winter").at("/bool/filter");
        assertEquals("winter", clauses.get(0).at("/term/brand").asText());
        assertTrue(clauses.get(1).has("script_score"));
    }

    @Test
    void truthTestsComplementTheWholeIndexedPredicate() {
        var match = rex.makeCall(EQUALS, brand, param);
        var notTrue = rex.makeCall(IS_NOT_TRUE, match);
        var notFalse = rex.makeCall(IS_NOT_FALSE, match);
        assertEquals(filter(match, "winter"), filter(notTrue, "winter").at("/bool/must_not"));
        assertEquals(filter(rex.makeCall(NOT, match), "winter"), filter(notFalse, "winter").at("/bool/must_not"));
        assertEquals(filter(match, "winter"), filter(rex.makeCall(NOT, notTrue), "winter"));
        assertTrue(filter(notTrue, null).has("match_all"));
        assertTrue(filter(notFalse, null).has("match_all"));
    }

    @Test
    void keepsFieldNamesAndRequestValuesOutOfPainlessSource() {
        var condition = rex.makeCall(EQUALS, rex.makeCall(LOWER, brand), param);
        String input = "a 'quoted' value with a newline\n";
        var script = filter(condition, input).at("/script_score/script");
        String source = script.get("source").asText();
        assertFalse(source.contains("brand"));
        assertFalse(source.contains(input));
        assertEquals("brand", script.at("/params/p0").asText());
        assertEquals(input, script.at("/params/p1").asText());
        assertEquals(source, filter(condition, null).at("/script_score/script/source").asText());
    }

    @Test
    void validatesUnknownNestedFunctionsEvenInsideOr() {
        var unsupported = rex.makeCall(CHAR_LENGTH, rex.makeCall(INITCAP, brand));
        var condition = rex.makeCall(OR, rex.makeCall(EQUALS, brand, param),
                rex.makeCall(IS_NULL, unsupported));
        assertThrows(IllegalArgumentException.class, () -> new OpenSearchQueryBuilder(fields, null).validate(condition, List.of(), List.of()));
    }

    @Test
    void combinesRangesWithNestedNegationAndDropsUnknownBranches() {
        var amount = rex.makeDynamicParam(price.getType(), 0);
        var lower = rex.makeCall(LESS_THAN_OR_EQUAL, amount, price);
        var upper = rex.makeCall(LESS_THAN, price, rex.makeBigintLiteral(BigDecimal.TEN));
        assertEquals(5, filter(lower, 5L).at("/range/price/gte").asInt());
        var outside = filter(rex.makeCall(NOT, rex.makeCall(AND, lower, upper)), 5L);
        assertEquals(1, outside.at("/bool/minimum_should_match").asInt());
        assertEquals(5, outside.at("/bool/should/0/range/price/lt").asInt());
        assertEquals(10, outside.at("/bool/should/1/range/price/gte").asInt());
        assertEquals(filter(upper, null), filter(rex.makeCall(OR, lower, upper), null));
        assertTrue(body(rex.makeCall(AND, lower, upper), null).isEmpty());
        assertTrue(body(rex.makeCall(NOT, lower), null).isEmpty());
        assertTrue(filter(null, null).has("match_all"));
    }

    @Test
    void escapesWildcardOperatorsAndExcludesMissingFieldsForNotLike() {
        var notLike = rex.makeCall(NOT, rex.makeCall(LIKE, brand, param));
        var query = filter(notLike, "a*?_%");
        assertEquals("brand", query.at("/bool/filter/exists/field").asText());
        assertEquals("a\\*\\??*", query.at("/bool/must_not/wildcard/brand").asText());
        assertTrue(body(notLike, null).isEmpty());
    }

    @Test
    void requestMembershipDeduplicatesTermsAndSeparatesNullFromEmpty() {
        var ids = rex.makeDynamicParam(tags.getType(), 0);
        var include = function("array_contains", ids, brand);
        var exclude = rex.makeCall(NOT, include);
        var values = Arrays.asList("book", null, "book", "movie");
        JsonNode terms = JSON.valueToTree(List.of("book", "movie"));
        assertEquals(terms, filter(include, values).at("/terms/brand"));
        assertEquals(terms, filter(exclude, values).at("/bool/must_not/terms/brand"));
        assertEquals("brand", filter(exclude, List.of()).at("/exists/field").asText());
        assertTrue(body(include, List.of()).isEmpty());
        assertTrue(body(exclude, null).isEmpty());
    }

    @Test
    void negatedTagFiltersRequireAnArrayEvenWhenTheBlockListIsEmpty() {
        var values = List.of("book", "movie");
        var list = rex.makeDynamicParam(tags.getType(), 0);
        var any = function("array_contains_any", tags, list);
        var all = function("array_contains_all", tags, list);
        var notAny = rex.makeCall(NOT, any);
        var notAll = rex.makeCall(NOT, all);
        assertEquals(JSON.<JsonNode>valueToTree(values), filter(any, values).at("/terms/tags"));
        var blocked = filter(notAny, values);
        assertEquals(filter(any, values), blocked.at("/bool/must_not"));
        var present = blocked.at("/bool/filter/script_score/script");
        assertEquals("tags", present.at("/params/p0").asText());
        assertScript(present,
                "def v0 = params['_source'][params.p0];",
                "return (v0 != null) ? 1.0 : 0.0;");
        assertEquals("movie", filter(all, values).at("/bool/filter/1/term/tags").asText());
        assertEquals(filter(all, values), filter(notAll, values).at("/bool/must_not"));
        assertEquals(blocked.at("/bool/filter"), filter(notAny, List.of()));
        assertEquals(blocked.at("/bool/filter"), filter(all, List.of()));
        assertTrue(body(notAll, List.of()).isEmpty());
        assertTrue(body(any, List.of()).isEmpty());
        assertTrue(body(notAny, null).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> body(all, Arrays.asList("book", null)));
    }

    @Test
    void translatesCaseGuardsWithThreeValuedLogicWithoutUsingScripts() {
        var over = rex.makeCall(GREATER_THAN, price, rex.makeBigintLiteral(BigDecimal.TEN));
        var guard = rex.makeCall(AND, over, rex.makeCall(EQUALS, brand, param));
        var otherwise = rex.makeCall(IS_NOT_TRUE, guard);
        var query = filter(otherwise, "book");
        assertEquals(filter(guard, "book"), query.at("/bool/must_not"));
        assertEquals("book", query.at("/bool/must_not/bool/filter/1/term/brand").asText());
        assertTrue(filter(otherwise, null).has("match_all"));
    }

    @Test
    void keepsNestedArithmeticInAFilterAndTextScoresInTheRankingQuery() {
        var score = function("text_match_phrase", param, brand);
        var net = rex.makeCall(MINUS, price, discount);
        var doubled = rex.makeCall(MULTIPLY, net, rex.makeBigintLiteral(BigDecimal.valueOf(2)));
        var limit = rex.makeDynamicParam(price.getType(), 1);
        var filter = rex.makeCall(AND, positive(0), rex.makeCall(LESS_THAN, doubled, limit));
        var minimum = rex.makeCall(GREATER_THAN_OR_EQUAL, rex.makeInputRef(score.getType(), fields.size()),
                rex.makeApproxLiteral(BigDecimal.valueOf(1.5)));
        var bound = new BoundFilter(rex.makeCall(AND, filter, minimum), new Object[]{"red fox", 400L});
        var sort = new RelFieldCollation(fields.size(), RelFieldCollation.Direction.DESCENDING);
        var request = new TextSearchRequest(bound, List.of(score), List.of(sort), 3);
        JsonNode body = JSON.valueToTree(new OpenSearchQueryBuilder(fields, bound).build(request));
        assertEquals(3, body.get("size").asInt());
        assertEquals(1.5d, body.get("min_score").asDouble());
        assertEquals("desc", body.at("/sort/0/_score").asText());
        assertEquals("red fox", body.at("/query/bool/should/0/match_phrase/brand/query").asText());
        var script = body.at("/query/bool/filter/bool/filter/1/script_score/script");
        assertEquals("price", script.at("/params/p0").asText());
        assertEquals("discount", script.at("/params/p1").asText());
        assertEquals(2, script.at("/params/p2").asInt());
        assertEquals(400, script.at("/params/p3").asInt());
        assertScript(script,
                "def v0 = params['_source'][params.p0];",
                "def v1 = v0 == null ? null : v0.longValue();",
                "def v2 = params['_source'][params.p1];",
                "def v3 = v2 == null ? null : v2.longValue();",
                "def v4 = v1 == null || v3 == null ? null : (v1 - v3);",
                "def v5 = v4 == null || params.p2 == null ? null : (v4 * params.p2);",
                "def v6 = v5 == null || params.p3 == null ? null : (v5 < params.p3);",
                "return (Boolean.TRUE.equals(v6)) ? 1.0 : 0.0;");
    }

    @Test
    void usesOneQueryForIdenticalMatchAndScoreAndSkipsBlankKeywords() {
        var score = function("text_match_all", param, brand);
        var order = List.of(new RelFieldCollation(1));
        var bound = new BoundFilter(positive(0), new Object[]{"red fox"});
        var request = new TextSearchRequest(bound, List.of(score), order, 4);
        JsonNode body = JSON.valueToTree(new OpenSearchQueryBuilder(fields, bound).build(request));
        assertEquals("and", body.at("/query/match/brand/operator").asText());
        assertTrue(body.get("track_scores").asBoolean());
        for (String term : new String[]{"  ", null}) {
            var empty = new BoundFilter(positive(0), new Object[]{term});
            var lookup = new TextSearchRequest(empty, List.of(score), order, 4);
            assertTrue(new OpenSearchQueryBuilder(fields, empty).build(lookup).isEmpty());
        }
    }

    @Test
    void onlyEvaluatesCastsInsideTheSelectedCaseBranch() {
        var guard = rex.makeCall(IS_NOT_TRUE, rex.makeCall(AND,
                rex.makeCall(EQUALS, brand, param), rex.makeCall(GREATER_THAN, price, discount)));
        var cast = rex.makeCall(price.getType(), CAST, List.of(brand));
        var choice = rex.makeCall(price.getType(), CASE, List.of(guard, price, cast));
        var query = filter(rex.makeCall(GREATER_THAN, choice, discount), "123");
        var script = query.at("/script_score/script");
        var source = script.get("source").asText();
        assertFalse(source.contains("123"));
        assertEquals(JSON.<JsonNode>valueToTree(Map.of("p0", "brand", "p1", "123", "p2", "price",
                "p3", "discount", "p4", "price", "p5", "brand", "p6", "discount")), script.get("params"));
        assertTrue(source.endsWith(String.join("\n",
                "def v9 = !Boolean.TRUE.equals(v1);",
                "if (Boolean.TRUE.equals(v9)) {",
                "def v10 = params['_source'][params.p4];",
                "def v11 = v10 == null ? null : v10.longValue();",
                "v0 = v11;",
                "} else {",
                "def v12 = params['_source'][params.p5];",
                "def v13 = v12 == null ? null : Long.parseLong(v12.trim());",
                "v0 = v13;",
                "}",
                "def v14 = params['_source'][params.p6];",
                "def v15 = v14 == null ? null : v14.longValue();",
                "def v16 = v0 == null || v15 == null ? null : (v0 > v15);",
                "return (Boolean.TRUE.equals(v16)) ? 1.0 : 0.0;")), source);
    }

    @Test
    void cardinalityUsesTheSourceArrayAndPreservesNullUnderNegation() {
        var length = rex.makeCall(CARDINALITY, tags);
        var limit = rex.makeDynamicParam(length.getType(), 0);
        var predicate = rex.makeCall(NOT, rex.makeCall(GREATER_THAN, length, limit));
        var script = filter(predicate, 2).at("/script_score/script");
        assertScript(script,
                "def v0 = params['_source'][params.p0];",
                "def v1 = v0 == null ? null : v0.size();",
                "def v2 = v1 == null || params.p1 == null ? null : (v1 > params.p1);",
                "return (Boolean.FALSE.equals(v2)) ? 1.0 : 0.0;");
        assertEquals("tags", script.at("/params/p0").asText());
        assertEquals(2, script.at("/params/p1").asInt());
        var zero = rex.makeExactLiteral(BigDecimal.ZERO);
        var fallback = rex.makeCall(length.getType(), COALESCE, List.of(length, zero));
        var coalesced = filter(rex.makeCall(EQUALS, fallback, limit), 2).at("/script_score/script");
        assertEquals("tags", coalesced.at("/params/p0").asText());
        assertEquals(0, coalesced.at("/params/p1").asInt(-1));
        assertEquals(2, coalesced.at("/params/p2").asInt());
        assertScript(coalesced,
                "def v0 = null;",
                "if (v0 == null) {",
                "def v1 = params['_source'][params.p0];",
                "def v2 = v1 == null ? null : v1.size();",
                "v0 = v2;",
                "}",
                "if (v0 == null) {",
                "v0 = params.p1;",
                "}",
                "def v3 = v0 == null || params.p2 == null ? null : (v0 == params.p2);",
                "return (Boolean.TRUE.equals(v3)) ? 1.0 : 0.0;");
    }

    @Test
    void projectsDifferentModesOnTheSameFieldWithoutAnyMatchFilter() {
        var bound = new BoundFilter(null, new Object[]{"red fox"});
        var request = new TextSearchRequest(bound, List.of(function("text_match_phrase", param, brand),
                function("text_match_all", param, brand)), List.of(new RelFieldCollation(fields.size() + 1)), 2);
        JsonNode body = JSON.valueToTree(new OpenSearchQueryBuilder(fields, bound).build(request));
        var query = body.at("/query/bool");
        assertEquals("and", query.at("/should/0/match/brand/operator").asText());
        assertTrue(query.at("/filter/bool/filter").has("match_all"));
        assertEquals("s0", query.at("/filter/bool/should/0/match_phrase/brand/_name").asText());
    }

    @Test
    void extraNamedScoresDoNotChangeTheRequiredFilterOrPrimaryScore() {
        var primary = function("text_match", param, brand);
        var extra = function("text_match_phrase", rex.makeDynamicParam(brand.getType(), 1), brand);
        var bound = new BoundFilter(rex.makeCall(OR, positive(0), positive(1)), new Object[]{"red", "blue"});
        var request = new TextSearchRequest(bound, List.of(primary, extra), List.of(new RelFieldCollation(1)), 2);
        JsonNode body = JSON.valueToTree(new OpenSearchQueryBuilder(fields, bound).build(request));
        var query = body.at("/query/bool");
        assertEquals("red", query.at("/should/0/match/brand/query").asText());
        assertEquals(0, query.get("minimum_should_match").intValue());
        var eligible = query.at("/filter/bool");
        assertEquals(1, eligible.at("/filter/bool/minimum_should_match").intValue());
        assertEquals(2, eligible.at("/filter/bool/should").size());
        assertEquals("s1", eligible.at("/should/0/match_phrase/brand/_name").asText());
        assertEquals("blue", eligible.at("/should/0/match_phrase/brand/query").asText());
        assertTrue(body.get("track_scores").asBoolean());
    }
}
