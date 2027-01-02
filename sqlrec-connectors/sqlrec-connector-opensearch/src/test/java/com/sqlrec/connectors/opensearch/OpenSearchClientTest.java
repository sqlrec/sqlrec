package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.TextSearchRequest;
import com.sun.net.httpserver.HttpServer;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;

import static org.apache.calcite.rel.RelFieldCollation.Direction.*;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.*;
import static org.junit.jupiter.api.Assertions.*;

class OpenSearchClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<FieldSchema> FIELDS = List.of(new FieldSchema("id", "INT"),
            new FieldSchema("title", "STRING"), new FieldSchema("body", "STRING"), new FieldSchema("category", "INT"));
    private static final RelFieldCollation TITLE = new RelFieldCollation(4, ASCENDING);
    private static final RelFieldCollation BODY = new RelFieldCollation(5, DESCENDING);
    private HttpServer server;
    private volatile ObjectNode response;
    private volatile JsonNode body;
    private final JavaTypeFactoryImpl types = new JavaTypeFactoryImpl();
    private final RexBuilder rex = new RexBuilder(types);
    private List<RexNode> projects;
    private RexNode match;
    private OpenSearchCalciteTable table;

    @BeforeEach
    void setUp() throws IOException {
        var text = types.createSqlType(SqlTypeName.VARCHAR);
        var term = rex.makeDynamicParam(text, 0);
        var title = rex.makeInputRef(text, 1);
        var content = rex.makeInputRef(text, 2);
        var score = new SqlFunction("text_match", SqlKind.OTHER_FUNCTION, ReturnTypes.DOUBLE,
                null, OperandTypes.ANY_ANY, SqlFunctionCategory.USER_DEFINED_FUNCTION);
        projects = List.of(rex.makeCall(score, term, title), rex.makeCall(score, term, content));
        var zero = rex.makeApproxLiteral(BigDecimal.ZERO);
        match = rex.makeCall(OR, rex.makeCall(GREATER_THAN, scoreRef(0), zero),
                rex.makeCall(GREATER_THAN, scoreRef(1), zero));

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/docs/_search", exchange -> {
            try {
                body = JSON.readTree(exchange.getRequestBody());
                byte[] bytes = JSON.writeValueAsBytes(response);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            } finally {
                exchange.close();
            }
        });
        server.start();
        var options = Map.of("url", "http://127.0.0.1:" + server.getAddress().getPort(), "index", "docs");
        table = new OpenSearchCalciteTable(new ConnectorTableMetadata("db", "docs", options, FIELDS, List.of("id")));
    }

    @AfterEach
    void close() {
        if (server != null) server.stop(0);
    }

    private RexNode scoreRef(int index) {
        return rex.makeInputRef(projects.get(index).getType(), FIELDS.size() + index);
    }

    private RexNode minimum(int index, RexNode bound) {
        return rex.makeCall(GREATER_THAN_OR_EQUAL, scoreRef(index), bound);
    }

    private TextSearchRequest request(RexNode condition, List<RelFieldCollation> order, Object... params) {
        table.validateTextSearch(condition, projects, order);
        return new TextSearchRequest(new BoundFilter(condition, params), projects, order, 2);
    }

    private static ObjectNode hit(int id, double ranking, String name, double extra) {
        var hit = JSON.createObjectNode().put("_id", String.valueOf(id)).put("_score", ranking);
        hit.putObject("_source").put("id", id);
        hit.putObject("matched_queries").put(name, extra);
        return hit;
    }

    private static ObjectNode results(ObjectNode... hits) {
        var result = JSON.createObjectNode();
        result.putObject("hits").set("hits", JSON.valueToTree(hits));
        return result;
    }

    @Test
    void pushesIndependentMinimaAndRestoresProjectionOrder() {
        var bound = rex.makeDynamicParam(types.createSqlType(SqlTypeName.DOUBLE), 1);
        var condition = rex.makeCall(AND, match, minimum(0, bound),
                minimum(0, rex.makeApproxLiteral(BigDecimal.ONE)), minimum(1, rex.makeApproxLiteral(BigDecimal.TEN)));
        var request = request(condition, List.of(BODY, new RelFieldCollation(0)), "fox", 2d);
        response = results(hit(1, 12, "s0", 3), hit(2, 11, "s0", 2));
        var rows = table.searchByTextImpl(request);
        assertArrayEquals(new Object[]{3d, 12d}, rows.get(0).values);
        assertArrayEquals(new Object[]{2d, 11d}, rows.get(1).values);
        assertEquals(2, body.get("size").intValue());
        assertFalse(body.has("track_total_hits"));
        assertEquals(10d, body.get("min_score").doubleValue());
        assertEquals("desc", body.at("/sort/0/_score").asText());
        assertEquals("asc", body.at("/sort/1/id/order").asText());
        assertEquals("fox", body.at("/query/bool/should/0/match/body/query").asText());
        JsonNode required = body.at("/query/bool/filter/bool/filter/bool/filter/1/function_score");
        assertEquals(2d, required.get("min_score").doubleValue());
        assertEquals("s0", required.at("/query/match/title/_name").asText());
        assertFalse(body.at("/query/bool/filter/bool").has("should"));
    }

    @Test
    void zeroLowerBoundAllowsAnUnmatchedField() {
        var condition = rex.makeCall(AND, match, minimum(0, rex.makeApproxLiteral(BigDecimal.ZERO)));
        response = results(hit(1, 3, "eligible", 0));
        var rows = table.searchByTextImpl(request(condition, List.of(BODY), "fox"));
        assertArrayEquals(new Object[]{0d, 3d}, rows.get(0).values);
        assertNull(body.findValue("function_score"));
        assertEquals("s0", body.at("/query/bool/filter/bool/should/0/match/title/_name").asText());
    }

    @Test
    void skipsNullAndRejectsInvalidBoundsBeforeSearching() {
        var bound = rex.makeDynamicParam(types.createSqlType(SqlTypeName.DOUBLE), 1);
        var condition = rex.makeCall(AND, match, minimum(0, rex.makeApproxLiteral(BigDecimal.ZERO)), minimum(0, bound));
        assertTrue(table.searchByTextImpl(request(condition, List.of(BODY), "fox", null)).isEmpty());
        for (double value : new double[]{-1d, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            var request = request(condition, List.of(BODY), "fox", value);
            var error = assertThrows(IllegalArgumentException.class, () -> table.searchByTextImpl(request));
            assertTrue(error.getMessage().contains("finite non-negative"));
        }
        assertNull(body);
    }

    @Test
    void rejectsIncompleteResponsesAndMissingNamedScores() {
        var request = request(match, List.of(BODY), "fox");
        var hit = hit(1, 3, "s0", 2);
        response = results(hit).put("terminated_early", true);
        assertThrows(IllegalStateException.class, () -> table.searchByTextImpl(request));
        response = results(hit).put("timed_out", true);
        assertThrows(IllegalStateException.class, () -> table.searchByTextImpl(request));
        response = results(hit);
        response.putObject("_shards").put("failed", 1);
        assertThrows(IllegalStateException.class, () -> table.searchByTextImpl(request));
        hit.remove("matched_queries");
        response = results(hit);
        assertThrows(UnsupportedOperationException.class, () -> table.searchByTextImpl(request));
    }

    @Test
    void rejectsUnsupportedCombinationsDuringPlanning() {
        var sort = assertThrows(IllegalArgumentException.class,
                () -> table.validateTextSearch(match, projects, List.of(BODY, TITLE)));
        assertTrue(sort.getMessage().contains("only one text match score"));
        var invalid = assertThrows(IllegalArgumentException.class,
                () -> table.validateTextSearch(match, projects, List.of(new RelFieldCollation(6))));
        assertTrue(invalid.getMessage().contains("Invalid text sort column"));
        var nested = rex.makeCall(OR, match, minimum(1, rex.makeApproxLiteral(BigDecimal.ONE)));
        var filter = assertThrows(IllegalArgumentException.class,
                () -> table.validateTextSearch(rex.makeCall(AND, match, nested), projects, List.of(TITLE)));
        assertTrue(filter.getMessage().contains("top-level AND"));
        assertThrows(IllegalArgumentException.class,
                () -> table.validateTextSearch(match, List.of(rex.makeLiteral(true)), List.of(TITLE)));
        assertNull(body);
    }
}
