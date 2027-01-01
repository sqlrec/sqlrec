package com.sqlrec.connectors.opensearch;

import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.TextSearchRequest;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/** Builds a JSON object tree. No query text or field values are interpolated into JSON. */
final class OpenSearchQueryBuilder {
    private static final Map<String, Object> NONE = Map.of("match_none", Map.of());
    private static final Map<String, Object> ALL = Map.of("match_all", Map.of());
    private final List<FieldSchema> fields;
    private final BoundFilter bindings;

    OpenSearchQueryBuilder(List<FieldSchema> fields, BoundFilter bindings) {
        this.fields = fields;
        this.bindings = bindings;
    }

    void validateFilter(RexNode condition) {
        predicate(condition, false);
    }

    Map<String, Object> build(TextSearchRequest request) {
        RexNode condition = bindings.getCondition();
        Map<String, Object> filter = condition == null ? ALL : predicate(condition, false);
        if (filter == NONE) return Map.of();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("size", request.getTopK());
        List<Object> sort = new ArrayList<>();
        boolean sortByScore = false;
        for (RelFieldCollation key : request.getOrderBy()) {
            String direction = key.getDirection().isDescending() ? "desc" : "asc";
            if (key.getFieldIndex() == fields.size()) {
                sort.add(Map.of("_score", direction));
                sortByScore = true;
            } else {
                String missing = key.nullDirection == RelFieldCollation.NullDirection.FIRST ? "_first" : "_last";
                sort.add(Map.of(fields.get(key.getFieldIndex()).getName(),
                        Map.of("order", direction, "missing", missing)));
            }
        }
        body.put("sort", sort);

        // The mandatory filter determines membership. Only the primary score can
        // affect _score, even when another field is the sole reason a hit qualifies.
        Map<String, Object> query = new LinkedHashMap<>();
        List<RexCall> scores = request.getScores();
        if (!scores.isEmpty()) {
            var primary = match(scores.get(0), null);
            if (!sortByScore) body.put("track_scores", true);
            if (request.getMinScore() != null) body.put("min_score", request.getMinScore());
            // A single match used for both selection and ranking needs just one query.
            if (scores.size() == 1 && primary.equals(filter)) {
                body.put("query", primary);
                return body;
            }
            query.put("should", List.of(primary));
            query.put("minimum_should_match", 0);
        }
        if (scores.size() > 1) {
            List<Object> extra = new ArrayList<>();
            for (int i = 1; i < scores.size(); i++) {
                extra.add(match(scores.get(i), "s" + i));
            }
            // Name the mandatory clause too so matched_queries is present even
            // when none of the additional score expressions matched this hit.
            query.put("filter", Map.of("bool", Map.of("_name", "eligible", "filter", filter,
                    "should", extra, "minimum_should_match", 0)));
        } else {
            query.put("filter", filter);
        }
        body.put("query", Map.of("bool", query));
        return body;
    }

    private Map<String, Object> match(RexCall call, String name) {
        List<RexNode> args = call.getOperands();
        Object text = value(args.get(0));
        List<String> names = args.subList(1, args.size()).stream().map(this::field)
                .distinct().collect(Collectors.toList());
        if (text == null || text.toString().isBlank()) return NONE;
        String op = call.getOperator().getName().toLowerCase(Locale.ROOT);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("query", text);
        if (name != null) params.put("_name", name);
        if (op.equals("text_match_all")) params.put("operator", "and");
        boolean phrase = op.equals("text_match_phrase");
        if (names.size() == 1) {
            return Map.of(phrase ? "match_phrase" : "match", Map.of(names.get(0), params));
        }
        params.put("fields", names);
        params.put("type", phrase ? "phrase" : "best_fields");
        return Map.of("multi_match", params);
    }

    // Push NOT down to leaves. In particular, NOT (x = y) must exclude missing x,
    // and a comparison to a NULL parameter is UNKNOWN in either polarity.
    private Map<String, Object> predicate(RexNode node, boolean negated) {
        if (node instanceof RexInputRef && node.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            return Map.of("term", Map.of(field(node), !negated));
        }
        if (node instanceof RexLiteral || node instanceof RexDynamicParam) {
            Object literal = value(node);
            return Boolean.valueOf(!negated).equals(literal) ? ALL : NONE;
        }
        if (!(node instanceof RexCall)) throw unsupported(node);
        RexCall call = (RexCall) node;
        List<RexNode> args = call.getOperands();
        RexNode first = args.get(0);
        switch (call.getKind()) {
            case AND:
            case OR:
                List<Map<String, Object>> parts = args.stream()
                        .map(child -> predicate(child, negated)).collect(Collectors.toList());
                return combine(parts, call.isA(SqlKind.AND) != negated);
            case NOT:
                return predicate(first, !negated);
            case IS_TRUE:
            case IS_FALSE:
            case IS_NOT_TRUE:
            case IS_NOT_FALSE:
                // CASE uses IS NOT TRUE for ELSE. Complement the matching documents
                // so that UNKNOWN is included, unlike SQL NOT applied to the operand.
                boolean testFalse = call.isA(SqlKind.IS_FALSE) || call.isA(SqlKind.IS_NOT_FALSE);
                boolean complement = call.isA(SqlKind.IS_NOT_TRUE) || call.isA(SqlKind.IS_NOT_FALSE);
                Map<String, Object> matches = predicate(first, testFalse);
                return complement != negated ? not(matches) : matches;
            case IS_NULL:
            case IS_NOT_NULL:
                if (!isField(first) || first.getType().getSqlTypeName() == SqlTypeName.ARRAY) {
                    return new OpenSearchFilterScript(this).predicate(call, negated);
                }
                Map<String, Object> exists = exists(field(first));
                return call.isA(SqlKind.IS_NULL) != negated ? not(exists) : exists;
            case LIKE:
                if (args.size() != 2) throw unsupported(call);
                return like(field(first), value(args.get(1)),
                        negated != call.getOperator().getName().equalsIgnoreCase("NOT LIKE"));
            case EQUALS:
            case NOT_EQUALS:
            case LESS_THAN:
            case LESS_THAN_OR_EQUAL:
            case GREATER_THAN:
            case GREATER_THAN_OR_EQUAL:
                return compare(call, negated);
            default:
                break;
        }
        String op = call.getOperator().getName().toLowerCase(Locale.ROOT);
        switch (op) {
            case "text_match":
            case "text_match_all":
            case "text_match_phrase":
                Map<String, Object> match = match(call, null);
                return negated ? not(match) : match;
            case "array_contains":
            case "array_contains_any":
            case "array_contains_all":
                return array(call, op, negated);
            default:
                if (node.getType().getSqlTypeName() != SqlTypeName.BOOLEAN) throw unsupported(call);
                return new OpenSearchFilterScript(this).predicate(call, negated);
        }
    }

    private static Map<String, Object> combine(List<Map<String, Object>> parts, boolean and) {
        if (parts.contains(and ? NONE : ALL)) return and ? NONE : ALL;
        parts.removeIf(p -> p == (and ? ALL : NONE));
        if (parts.isEmpty()) return and ? ALL : NONE;
        if (parts.size() == 1) return parts.get(0);
        return Map.of("bool", and ? Map.of("filter", parts) : Map.of("should", parts, "minimum_should_match", 1));
    }

    private Map<String, Object> compare(RexCall call, boolean negated) {
        RexNode a = call.getOperands().get(0);
        RexNode b = call.getOperands().get(1);
        if (!(isField(a) && BoundFilter.isValue(b) || isField(b) && BoundFilter.isValue(a))) {
            return new OpenSearchFilterScript(this).predicate(call, negated);
        }
        boolean reversed = !isField(a);
        String field = field(reversed ? b : a);
        Object value = value(reversed ? a : b);
        if (value == null) return NONE;
        SqlKind op = reversed ? call.getKind().reverse() : call.getKind();
        if (negated) op = op.negateNullSafe();
        String bound;
        switch (op) {
            case EQUALS: return Map.of("term", Map.of(field, value));
            case NOT_EQUALS: return exclude(field, Map.of("term", Map.of(field, value)));
            case LESS_THAN: bound = "lt"; break;
            case LESS_THAN_OR_EQUAL: bound = "lte"; break;
            case GREATER_THAN: bound = "gt"; break;
            case GREATER_THAN_OR_EQUAL: bound = "gte"; break;
            default: throw unsupported(call);
        }
        return Map.of("range", Map.of(field, Map.of(bound, value)));
    }

    private Map<String, Object> array(RexCall call, String op, boolean negated) {
        RexNode a = call.getOperands().get(0);
        RexNode b = call.getOperands().get(1);
        boolean contains = op.equals("array_contains");
        if (contains && isField(b)) {
            String field = field(b);
            Object input = value(a);
            if (input == null) return NONE;
            if (!(input instanceof List)) throw unsupported(call);
            List<?> ids = ((List<?>) input).stream().filter(v -> v != null).distinct().collect(Collectors.toList());
            if (ids.isEmpty()) return negated ? exists(field) : NONE;
            Map<String, Object> terms = Map.of("terms", Map.of(field, ids));
            return negated ? exclude(field, terms) : terms;
        }
        if (a.getType().getSqlTypeName() != SqlTypeName.ARRAY) throw unsupported(call);
        String field = field(a);
        Object input = value(b);
        if (input == null) return NONE;
        Map<String, Object> positive;
        if (contains) {
            positive = Map.of("term", Map.of(field, input));
        } else {
            if (!(input instanceof List)) throw unsupported(call);
            List<?> elements = (List<?>) input;
            if (elements.stream().anyMatch(v -> v == null)) throw unsupported(call);
            boolean any = op.equals("array_contains_any");
            if (elements.isEmpty()) {
                return any == negated ? new OpenSearchFilterScript(this).present(a) : NONE;
            }
            positive = any ? Map.of("terms", Map.of(field, elements))
                    : Map.of("bool", Map.of("filter", elements.stream()
                            .map(v -> Map.of("term", Map.of(field, v))).collect(Collectors.toList())));
        }
        if (!negated) return positive;
        // Indexed terms cannot distinguish [] (passes NOT contains) from a missing array (UNKNOWN).
        return Map.of("bool", Map.of("filter", new OpenSearchFilterScript(this).present(a), "must_not", positive));
    }

    private static Map<String, Object> like(String field, Object pattern, boolean negated) {
        if (pattern == null) return NONE;
        StringBuilder wildcard = new StringBuilder();
        for (char c : pattern.toString().toCharArray()) {
            if (c == '*' || c == '?' || c == '\\') wildcard.append('\\');
            wildcard.append(c == '%' ? '*' : c == '_' ? '?' : c);
        }
        Map<String, Object> query = Map.of("wildcard", Map.of(field, wildcard.toString()));
        return negated ? exclude(field, query) : query;
    }

    private static Map<String, Object> exists(String field) {
        return Map.of("exists", Map.of("field", field));
    }

    private static Map<String, Object> exclude(String field, Map<String, Object> query) {
        return Map.of("bool", Map.of("filter", exists(field), "must_not", query));
    }

    private static Map<String, Object> not(Map<String, Object> query) {
        if (query == NONE) return ALL;
        return Map.of("bool", Map.of("must_not", query));
    }

    private boolean isField(RexNode node) {
        return node instanceof RexInputRef;
    }

    String field(RexNode node) {
        if (!isField(node)) throw unsupported(node);
        return fields.get(((RexInputRef) node).getIndex()).getName();
    }

    Object value(RexNode node) {
        if (!BoundFilter.isValue(node)) throw unsupported(node);
        // During planning validate the entire template, including branches a request can skip.
        return bindings == null ? null : bindings.value(node);
    }

    static IllegalArgumentException unsupported(RexNode node) {
        return new IllegalArgumentException("Unsupported OpenSearch predicate or operand: " + node);
    }
}
