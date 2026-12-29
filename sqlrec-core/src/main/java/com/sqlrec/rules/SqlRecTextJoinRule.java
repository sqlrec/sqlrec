package com.sqlrec.rules;

import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.utils.FilterUtils;
import com.sqlrec.node.SqlrecEnumerableTextLookupJoin;
import com.sqlrec.udf.SqlRecScalarFunctionImpl;
import com.sqlrec.udf.scalar.TextMatchFunction;
import com.sqlrec.udf.scalar.TextScoreFunction;
import com.sqlrec.utils.NodeUtils;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableProject;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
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
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Like vector lookup, ORDER BY and LIMIT belong to each left row. */
final class SqlRecTextJoinRule extends RelOptRule {
    static final SqlRecTextJoinRule INSTANCE = new SqlRecTextJoinRule();

    private SqlRecTextJoinRule() {
        super(operand(LogicalSort.class, operand(LogicalProject.class,
                operand(LogicalFilter.class, operand(LogicalJoin.class, any())))));
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        LogicalSort sort = call.rel(0);
        // Calcite also explores a separate Limit above a fetch-less Sort.
        // Only the combined node can implement per-input Top K.
        if (sort.fetch == null) return;
        LogicalProject project = call.rel(1);
        LogicalFilter filter = call.rel(2);
        LogicalJoin join = call.rel(3);
        if (join.getJoinType() != JoinRelType.INNER || !NodeUtils.isTrueCondition(join)) return;
        var table = NodeUtils.getScanTable(join.getRight());
        TextSearchable source = table == null ? null : table.unwrap(TextSearchable.class);
        if (source == null) return;

        RexBuilder builder = join.getCluster().getRexBuilder();
        int leftSize = join.getLeft().getRowType().getFieldCount();
        int rightSize = join.getRight().getRowType().getFieldCount();
        // IN lists and ranges may already be compacted into Calcite SEARCH/Sarg calls.
        var condition = FilterUtils.stripWideningVarcharCasts(
                RexUtil.expandSearch(builder, null, filter.getCondition()));
        if (!requiresMatch(condition)) {
            throw new IllegalArgumentException("Every text lookup branch requires a positive text_match predicate");
        }
        if (!(sort.fetch instanceof RexLiteral limit)
                || (sort.offset != null && (!(sort.offset instanceof RexLiteral offset)
                || RexLiteral.intValue(offset) != 0))) {
            throw new IllegalArgumentException("Text lookup requires a literal LIMIT and no OFFSET");
        }

        List<RexNode> local = new ArrayList<>();
        List<RexNode> remote = new ArrayList<>();
        Scores scores = new Scores();
        Double minimum = null;
        for (RexNode part : RelOptUtil.conjunctions(condition)) {
            if (part instanceof RexCall cmp && cmp.isA(SqlKind.GREATER_THAN_OR_EQUAL)
                    && isScore(cmp.getOperands().get(0))) {
                if (!(cmp.getOperands().get(1) instanceof RexLiteral literal)
                        || !(literal.getValue() instanceof Number number) || number.doubleValue() < 0) {
                    throw new IllegalArgumentException("Expected text_score(...) >= non-negative constant");
                }
                scores.rankBy((RexCall) cmp.getOperands().get(0));
                minimum = minimum == null ? number.doubleValue() : Math.max(minimum, number.doubleValue());
            } else if (RelOptUtil.InputFinder.bits(part).length() <= leftSize) {
                if (requiresMatch(part)) {
                    throw new IllegalArgumentException("text_match requires a document column");
                }
                local.add(part);
            } else {
                remote.add(part);
            }
        }
        RexNode pushed = RexUtil.composeConjunction(builder, remote);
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
        int topK = RexLiteral.intValue(limit);
        if (topK <= 0 || order.isEmpty()) {
            throw new IllegalArgumentException("Text lookup requires ORDER BY and a positive LIMIT");
        }
        source.validateJoinFilter(pushed, leftSize);

        RelNode left = join.getLeft();
        if (!local.isEmpty()) left = LogicalFilter.create(left, RexUtil.composeConjunction(builder, local));
        var lookup = new SqlrecEnumerableTextLookupJoin(convert(left, EnumerableConvention.INSTANCE),
                convert(join.getRight(), EnumerableConvention.INSTANCE), pushed,
                scores.bind(pushed, builder), order, minimum, topK);
        var result = EnumerableProject.create(lookup, projects, project.getRowType());
        call.transformTo(result.copy(result.getTraitSet().replace(sort.getCollation()),
                lookup, projects, project.getRowType()));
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

    private static boolean requiresMatch(RexNode node) {
        if (!(node instanceof RexCall call)) return false;
        if (call.isA(SqlKind.AND)) return call.getOperands().stream().anyMatch(SqlRecTextJoinRule::requiresMatch);
        if (call.isA(SqlKind.OR)) return call.getOperands().stream().allMatch(SqlRecTextJoinRule::requiresMatch);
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
