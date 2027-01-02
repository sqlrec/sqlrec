package com.sqlrec.connectors.opensearch;

import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.TextSearchRequest;
import org.apache.calcite.plan.RelOptUtil;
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
    private List<RexNode> projects;
    private int primaryIndex;

    OpenSearchQueryBuilder(List<FieldSchema> fields, BoundFilter bindings) {
        this.fields = fields;
        this.bindings = bindings;
    }

    void validate(RexNode condition, List<RexNode> projects, List<RelFieldCollation> orderBy) {
        translate(condition, projects, orderBy);
    }

    Map<String, Object> build(TextSearchRequest request) {
        var body = translate(bindings.getCondition(), request.getProjects(), request.getOrderBy());
        if (!body.isEmpty()) body.put("size", request.getTopK());
        return body;
    }

    // Named query scores fill the other slots. Field-only ordering can use any primary.
    int primaryIndex() {
        return primaryIndex;
    }

    private Map<String, Object> translate(RexNode condition, List<RexNode> projects, List<RelFieldCollation> orderBy) {
        Map<String, Object> body = new LinkedHashMap<>();
        int ranked = addSort(body, orderBy, projects.size());
        primaryIndex = ranked < 0 ? 0 : ranked;
        this.projects = projects;
        List<Map<String, Object>> scores = new ArrayList<>();
        for (int i = 0; i < projects.size(); i++) {
            scores.add(match(projects.get(i), i == primaryIndex ? null : "s" + i));
        }

        List<Map<String, Object>> filters = new ArrayList<>();
        Map<Integer, Double> minima = new LinkedHashMap<>();
        for (RexNode part : RelOptUtil.conjunctions(condition)) {
            if (part.isA(SqlKind.GREATER_THAN_OR_EQUAL) && isScore(((RexCall) part).getOperands().get(0))) {
                addMinimum((RexCall) part, minima, filters);
            } else {
                filters.add(predicate(part, false));
            }
        }
        // Only the ranking score uses the request-level min_score. Each other
        // threshold applies to its own subquery without contributing to _score.
        for (var entry : minima.entrySet()) {
            int index = entry.getKey();
            double minimum = entry.getValue();
            if (minimum > 0 && scores.get(index) == NONE) return Map.of();
            if (index == primaryIndex) {
                body.put("min_score", minimum);
            } else if (minimum > 0) {
                filters.add(Map.of("function_score", Map.of("query", scores.get(index), "min_score", minimum)));
            }
        }
        var filter = combine(filters, true);
        if (filter == NONE) return Map.of();
        Map<String, Object> query = new LinkedHashMap<>();
        if (!scores.isEmpty()) {
            var primary = scores.get(primaryIndex);
            if (ranked < 0) body.put("track_scores", true);
            if (scores.size() == 1 && primary.equals(filter)) {
                body.put("query", primary);
                return body;
            }
            query.put("should", List.of(primary));
            query.put("minimum_should_match", 0);
        }
        if (scores.size() > 1) {
            // A positive minimum already added its named query to the mandatory filter.
            List<Object> extra = new ArrayList<>();
            for (int i = 0; i < scores.size(); i++) {
                if (i != primaryIndex && minima.getOrDefault(i, 0d) == 0) extra.add(scores.get(i));
            }
            Map<String, Object> eligible = new LinkedHashMap<>();
            eligible.put("_name", "eligible");
            eligible.put("filter", filter);
            if (!extra.isEmpty()) {
                eligible.put("should", extra);
                eligible.put("minimum_should_match", 0);
            }
            filter = Map.of("bool", eligible);
        }
        query.put("filter", filter);
        body.put("query", Map.of("bool", query));
        return body;
    }

    // Return the project used for _score sorting, or -1 for document-only ordering.
    private int addSort(Map<String, Object> body, List<RelFieldCollation> orderBy, int projectCount) {
        List<Object> sort = new ArrayList<>();
        int ranked = -1;
        for (RelFieldCollation key : orderBy) {
            int index = key.getFieldIndex();
            if (index < 0 || index >= fields.size() + projectCount) {
                throw new IllegalArgumentException("Invalid text sort column: " + index);
            }
            String direction = key.getDirection().isDescending() ? "desc" : "asc";
            if (index >= fields.size()) {
                int slot = index - fields.size();
                if (ranked >= 0 && ranked != slot) {
                    throw new IllegalArgumentException("OpenSearch can sort by only one text match score");
                }
                ranked = slot;
                sort.add(Map.of("_score", direction));
            } else {
                String missing = key.nullDirection == RelFieldCollation.NullDirection.FIRST ? "_first" : "_last";
                sort.add(Map.of(fields.get(index).getName(), Map.of("order", direction, "missing", missing)));
            }
        }
        body.put("sort", sort);
        return ranked;
    }

    private boolean isScore(RexNode node) {
        return node instanceof RexInputRef && ((RexInputRef) node).getIndex() >= fields.size();
    }

    private void addMinimum(RexCall part, Map<Integer, Double> minima, List<Map<String, Object>> filters) {
        List<RexNode> args = part.getOperands();
        int index = ((RexInputRef) args.get(0)).getIndex() - fields.size();
        RexNode bound = args.get(1);
        if (index >= projects.size() || !BoundFilter.isValue(bound)
                || !SqlTypeName.NUMERIC_TYPES.contains(bound.getType().getSqlTypeName())) {
            throw new IllegalArgumentException("Score threshold requires a number or numeric request column: " + part);
        }
        if (bindings == null && bound instanceof RexDynamicParam) return;
        Object value = (bindings == null ? BoundFilter.ALL : bindings).value(bound);
        if (value == null) {
            filters.add(NONE);
            return;
        }
        if (!(value instanceof Number)) throw unsupported(bound);
        double minimum = ((Number) value).doubleValue();
        if (!Double.isFinite(minimum) || minimum < 0) {
            throw new IllegalArgumentException("Expected a finite non-negative score threshold");
        }
        minima.merge(index, minimum, Math::max);
    }

    private static String operator(RexCall call) {
        return call.getOperator().getName().toLowerCase(Locale.ROOT);
    }

    private Map<String, Object> match(RexNode project, String name) {
        if (!(project instanceof RexCall)) throw unsupported(project);
        RexCall call = (RexCall) project;
        String op = operator(call);
        if (!op.equals("text_match") && !op.equals("text_match_all") && !op.equals("text_match_phrase")) {
            throw unsupported(call);
        }
        List<RexNode> args = call.getOperands();
        if (args.size() < 2) throw unsupported(call);
        Object text = value(args.get(0));
        List<String> names = args.subList(1, args.size()).stream().map(this::field)
                .distinct().collect(Collectors.toList());
        if (text == null || text.toString().isBlank()) return NONE;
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
        String op = operator(call);
        switch (op) {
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

    // Keep hit tests inside their AND/OR/NOT branch. Only the projection needs a named query.
    private Map<String, Object> scoreTest(RexInputRef ref, SqlKind op, RexNode bound, boolean negated) {
        int index = ref.getIndex() - fields.size();
        Object value = bound instanceof RexLiteral ? ((RexLiteral) bound).getValue3() : null;
        if (index >= projects.size() || !(value instanceof Number) || ((Number) value).doubleValue() != 0) {
            throw new IllegalArgumentException("Expected a comparison with zero or >= threshold as a top-level AND condition");
        }
        var query = match(projects.get(index), null);
        switch (op) {
            case GREATER_THAN:
            case NOT_EQUALS:
                return negated ? not(query) : query;
            case LESS_THAN_OR_EQUAL:
            case EQUALS:
                return negated ? query : not(query);
            default:
                throw new IllegalArgumentException("Score thresholds require a top-level AND condition");
        }
    }

    private Map<String, Object> compare(RexCall call, boolean negated) {
        RexNode a = call.getOperands().get(0);
        RexNode b = call.getOperands().get(1);
        if (isScore(a)) return scoreTest((RexInputRef) a, call.getKind(), b, negated);
        if (isScore(b)) return scoreTest((RexInputRef) b, call.getKind().reverse(), a, negated);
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
        return node instanceof RexInputRef && ((RexInputRef) node).getIndex() < fields.size();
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
