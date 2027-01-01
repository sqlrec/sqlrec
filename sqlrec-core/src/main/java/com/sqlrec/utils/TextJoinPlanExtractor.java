package com.sqlrec.utils;

import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.utils.FilterUtils;
import com.sqlrec.udf.SqlRecScalarFunctionImpl;
import com.sqlrec.udf.scalar.TextMatchFunction;
import com.sqlrec.udf.scalar.TextScoreFunction;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Extracts the document filters, score bindings and ordering for one request. */
public final class TextJoinPlanExtractor {
    private TextJoinPlanExtractor() {}

    public record TextLookupPlan(int topK, LookupJoinUtils.Filters filters, LookupFilterPlan lookup,
                                 List<RelFieldCollation> order, List<RexNode> projects) {}

    public static Optional<TextLookupPlan> extract(
            LogicalSort sort, LogicalProject project, LogicalFilter filter, LogicalJoin join) {
        // Calcite also explores a separate Limit above a fetch-less Sort.
        // Only the combined node can implement per-input Top K.
        if (sort.fetch == null) return Optional.empty();
        if (join.getJoinType() != JoinRelType.INNER || !NodeUtils.isTrueCondition(join)) return Optional.empty();
        var table = NodeUtils.getScanTable(join.getRight());
        TextSearchable source = table == null ? null : table.unwrap(TextSearchable.class);
        if (source == null) return Optional.empty();

        RexBuilder builder = join.getCluster().getRexBuilder();
        int leftSize = join.getLeft().getRowType().getFieldCount();
        int rightSize = join.getRight().getRowType().getFieldCount();
        int topK = LookupJoinUtils.topK(sort, "Text");
        var filters = LookupJoinUtils.split(builder, filter == null ? null : filter.getCondition(),
                leftSize, TextJoinPlanExtractor::isScore);
        if (containsMatch(filters.local())) {
            throw new IllegalArgumentException("text_match requires a document column");
        }
        // A bounded field-only lookup needs no keywords. In a text lookup, keep the
        // positive-match guard so a metadata-only OR branch cannot bypass the query.
        if (filters.remote() == null) {
            filters = new LookupJoinUtils.Filters(filters.local(), builder.makeLiteral(true), filters.scoreFilters());
        }
        RexNode pushed = filters.remote();
        if (containsMatch(pushed) && !requiresMatch(pushed)) {
            throw new IllegalArgumentException("Every text lookup branch requires a positive text_match predicate");
        }
        validateMatchFields(pushed, leftSize);

        Scores scores = new Scores();
        for (RexCall cmp : filters.scoreFilters()) {
            if (!cmp.isA(SqlKind.GREATER_THAN_OR_EQUAL)
                    || LookupJoinUtils.thresholdOperand(cmp) instanceof RexLiteral literal
                    && literal.getValue() instanceof Number number && number.doubleValue() < 0) {
                throw new IllegalArgumentException("Expected text_score(...) >= non-negative constant or request column");
            }
            scores.rankBy((RexCall) cmp.getOperands().get(0));
        }

        List<RelFieldCollation> order = new ArrayList<>();
        for (RelFieldCollation key : sort.getCollation().getFieldCollations()) {
            RexNode expr = project.getProjects().get(key.getFieldIndex());
            if (isScore(expr)) {
                scores.rankBy((RexCall) expr);
                order.add(key.withFieldIndex(rightSize));
            } else if (expr instanceof RexInputRef ref && ref.getIndex() >= leftSize) {
                order.add(key.withFieldIndex(ref.getIndex() - leftSize));
            } else {
                throw new IllegalArgumentException("Order text results by document columns or text_score");
            }
        }

        // Calcite may append hidden ORDER BY expressions. Replace all occurrences,
        // including SELECT aliases, with references to the same returned score.
        int firstScore = leftSize + rightSize;
        var rewrite = new RexShuttle() {
            @Override public RexNode visitCall(RexCall expr) {
                if (isScore(expr)) {
                    return new RexInputRef(firstScore + scores.index(expr), expr.getType());
                }
                if (isMatch(expr)) throw new IllegalArgumentException("Use text_match in WHERE only");
                return super.visitCall(expr);
            }
        };
        List<RexNode> projects = project.getProjects().stream().map(p -> p.accept(rewrite)).toList();
        if (order.isEmpty()) throw new IllegalArgumentException("Text lookup requires ORDER BY");
        var lookup = new LookupFilterPlan(pushed, leftSize, scores.bind(pushed, builder));
        source.validateFilter(lookup.condition());
        return Optional.of(new TextLookupPlan(topK, filters, lookup, List.copyOf(order), projects));
    }

    // A catalog UDF can override a built-in name. Only rewrite the actual placeholders.
    private static boolean isPlaceholder(RexNode node, Class<?> implementation) {
        return node instanceof RexCall call
                && call.getOperator() instanceof SqlUserDefinedFunction udf
                && udf.getFunction() instanceof SqlRecScalarFunctionImpl scalar
                && scalar.method.getDeclaringClass() == implementation;
    }

    private static boolean isMatch(RexCall call) {
        return isPlaceholder(call, TextMatchFunction.class);
    }

    private static boolean isScore(RexNode node) {
        return isPlaceholder(node, TextScoreFunction.class);
    }

    private static boolean containsMatch(RexNode node) {
        return node instanceof RexCall call
                && (isMatch(call) || call.getOperands().stream().anyMatch(TextJoinPlanExtractor::containsMatch));
    }

    // A request-only text_match must never be projected as an ordinary scalar function.
    private static void validateMatchFields(RexNode node, int leftSize) {
        if (!(node instanceof RexCall call)) return;
        if (isMatch(call) && call.getOperands().stream().skip(1)
                .anyMatch(field -> !(field instanceof RexInputRef ref) || ref.getIndex() < leftSize)) {
            throw new IllegalArgumentException("text_match requires document columns after the search term");
        }
        call.getOperands().forEach(child -> validateMatchFields(child, leftSize));
    }

    private static boolean requiresMatch(RexNode node) {
        if (!(node instanceof RexCall call)) return false;
        if (call.isA(SqlKind.AND)) return call.getOperands().stream().anyMatch(TextJoinPlanExtractor::requiresMatch);
        if (call.isA(SqlKind.OR)) return call.getOperands().stream().allMatch(TextJoinPlanExtractor::requiresMatch);
        return isMatch(call);
    }

    private static final class Scores {
        private final Map<RexCall, Integer> slots = new LinkedHashMap<>();

        int index(RexCall score) {
            return slots.computeIfAbsent((RexCall) FilterUtils.stripWideningVarcharCasts(score), k -> slots.size());
        }

        void rankBy(RexCall call) {
            if (index(call) != 0) {
                throw new IllegalArgumentException("ORDER BY and minimum score must use a single text_score expression");
            }
        }

        List<RexCall> bind(RexNode filter, RexBuilder builder) {
            List<RexCall> matches = new ArrayList<>();
            collectMatches(filter, matches);
            return slots.keySet().stream().map(score -> {
                var args = score.getOperands();
                SqlOperator mode = null;
                for (RexNode field : args.subList(1, args.size())) {
                    boolean bound = false;
                    for (RexCall match : matches) {
                        var operands = match.getOperands();
                        if (operands.get(0).equals(args.get(0))
                                && operands.subList(1, operands.size()).contains(field)) {
                            if (mode != null && !mode.equals(match.getOperator())) {
                                throw new IllegalArgumentException("Ambiguous text match mode for " + score);
                            }
                            mode = match.getOperator();
                            bound = true;
                        }
                    }
                    if (!bound) throw new IllegalArgumentException("No matching WHERE clause for " + score);
                }
                return (RexCall) builder.makeCall(mode, args);
            }).toList();
        }

        private static void collectMatches(RexNode node, List<RexCall> matches) {
            if (!(node instanceof RexCall call)) return;
            if (isMatch(call)) matches.add(call);
            if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
                call.getOperands().forEach(child -> collectMatches(child, matches));
            }
        }
    }
}
