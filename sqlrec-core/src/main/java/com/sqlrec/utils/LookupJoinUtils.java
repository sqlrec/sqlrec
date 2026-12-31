package com.sqlrec.utils;

import com.sqlrec.common.internal.SqlRecDataContext;
import com.sqlrec.common.utils.FilterUtils;
import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.enumerable.EnumerableProject;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;

/** Common SQL semantics of per-input vector and document lookups. */
public final class LookupJoinUtils {
    private static final Logger log = LoggerFactory.getLogger(LookupJoinUtils.class);

    private LookupJoinUtils() {}

    public record Filters(RexNode local, RexNode remote, List<RexCall> scoreFilters) {
        public RelNode filterLeft(RelNode left) {
            return local == null ? left : LogicalFilter.create(left, local);
        }
    }

    public static Filters split(RexBuilder builder, RexNode condition, int leftSize,
                                Predicate<RexNode> isScore) {
        if (condition == null) return new Filters(null, null, List.of());
        // Calcite can compact IN, BETWEEN and same-column comparisons into SEARCH.
        RexNode expanded = FilterUtils.stripWideningVarcharCasts(RexUtil.expandSearch(builder, null, condition));
        List<RexNode> local = new ArrayList<>();
        List<RexNode> remote = new ArrayList<>();
        List<RexCall> scores = new ArrayList<>();
        // Keep OR subtrees intact. A partial remote filter changes the candidate set before Top K.
        for (RexNode part : RelOptUtil.conjunctions(expanded)) {
            if (part instanceof RexCall cmp && (cmp.isA(SqlKind.GREATER_THAN_OR_EQUAL)
                    || cmp.isA(SqlKind.LESS_THAN_OR_EQUAL)) && isScore.test(cmp.getOperands().get(0))) {
                RexNode bound = thresholdOperand(cmp);
                if (!(bound instanceof RexLiteral || bound instanceof RexInputRef ref && ref.getIndex() < leftSize)
                        || !SqlTypeName.NUMERIC_TYPES.contains(bound.getType().getSqlTypeName())) {
                    throw new IllegalArgumentException("Score threshold requires a number or numeric request column: " + cmp);
                }
                scores.add(cmp);
            } else if (RelOptUtil.InputFinder.bits(part).length() <= leftSize) {
                local.add(part);
            } else {
                remote.add(part);
            }
        }
        return new Filters(RexUtil.composeConjunction(builder, local, true),
                RexUtil.composeConjunction(builder, remote, true), List.copyOf(scores));
    }

    /** Calcite can widen a numeric request column to match the DOUBLE score. */
    static RexNode thresholdOperand(RexCall comparison) {
        RexNode bound = comparison.getOperands().get(1);
        if (bound instanceof RexCall cast && cast.isA(SqlKind.CAST)
                && cast.getType().getSqlTypeName() == SqlTypeName.DOUBLE) {
            return cast.getOperands().get(0);
        }
        return bound;
    }

    /** Combine bounds on the same score. A NULL bound makes the conjunction UNKNOWN. */
    public static Double threshold(List<RexCall> filters, Object[] row) {
        Double result = null;
        for (RexCall cmp : filters) {
            RexNode operand = thresholdOperand(cmp);
            Object value = operand instanceof RexLiteral literal
                    ? literal.getValue() : row[((RexInputRef) operand).getIndex()];
            if (value == null) return null;
            if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())) {
                throw new IllegalArgumentException("Invalid score threshold: " + value);
            }
            double bound = number.doubleValue();
            if (result == null) result = bound;
            else if (cmp.isA(SqlKind.LESS_THAN_OR_EQUAL)) result = Math.min(result, bound);
            else result = Math.max(result, bound);
        }
        return result;
    }

    public static int topK(LogicalSort sort, String lookup) {
        if (sort.offset != null && (!(sort.offset instanceof RexLiteral offset)
                || !(offset.getValue() instanceof BigDecimal value) || value.signum() != 0)) {
            throw new IllegalArgumentException(lookup + " lookup only supports OFFSET 0");
        }
        if (!(sort.fetch instanceof RexLiteral limit) || !(limit.getValue() instanceof BigDecimal size)
                || size.signum() <= 0 || size.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
            throw new IllegalArgumentException(lookup + " lookup requires a positive integer LIMIT");
        }
        return size.intValueExact();
    }

    /** Only a zero recall ratio disables the lookup. */
    static int resolveRecallTopK(DataContext context, String tableName, int topK) {
        if (!(context instanceof SqlRecDataContext sqlContext)) return topK;

        String key = "RECALL_RATIO." + tableName;
        String value = sqlContext.getVariable(key);
        if (value == null) return topK;

        double ratio;
        try {
            ratio = Double.parseDouble(value);
        } catch (NumberFormatException e) {
            log.warn("Invalid {}={}, keeping original TopK {}", key, value, topK, e);
            return topK;
        }
        if (!Double.isFinite(ratio) || ratio < 0 || ratio > 1) {
            log.warn("{}={} is outside [0, 1], keeping original TopK {}", key, value, topK);
            return topK;
        }
        if (ratio == 0) return 0;
        return Math.max(1, (int) (topK * ratio));
    }

    // The lookup already applies ORDER BY and LIMIT per input. Avoid a second, global sort.
    public static RelNode project(RelNode lookup, LogicalProject project, List<RexNode> expressions, LogicalSort sort) {
        var result = EnumerableProject.create(lookup, expressions, project.getRowType());
        return result.copy(result.getTraitSet().replace(sort.getCollation()), lookup, expressions, project.getRowType());
    }

    public static Object[] inputRow(Object value, int leftSize) {
        Object[] row = value instanceof Object[] array ? array : new Object[]{value};
        // Function inputs can have extra columns. Right field offsets use the declared width.
        if (leftSize < 0) return row;
        if (row.length < leftSize) throw new IllegalArgumentException("Incomplete lookup input");
        return row.length == leftSize ? row : Arrays.copyOf(row, leftSize, Object[].class);
    }
}
