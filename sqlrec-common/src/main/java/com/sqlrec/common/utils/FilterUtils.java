package com.sqlrec.common.utils;

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/** Backend-neutral helpers for filter predicates and patterns. */
public final class FilterUtils {
    private FilterUtils() {
    }

    /**
     * Returns an evaluator for a request-only leaf in a lookup filter, or null for other nodes.
     * The evaluator itself returns null for SQL UNKNOWN, including under NOT.
     */
    public static Function<Object[], Boolean> requestPredicate(RexNode node, int leftSize) {
        if (isRequestField(node, leftSize) && node.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            int index = ((RexInputRef) node).getIndex();
            return row -> (Boolean) row[index];
        }
        if (!(node instanceof RexCall)) return null;
        List<RexNode> args = ((RexCall) node).getOperands();
        if (args.size() == 1 && isRequestField(args.get(0), leftSize)) {
            int index = ((RexInputRef) args.get(0)).getIndex();
            if (node.isA(SqlKind.IS_NULL)) return row -> row[index] == null;
            if (node.isA(SqlKind.IS_NOT_NULL)) return row -> row[index] != null;
            if (node.isA(SqlKind.NOT) && args.get(0).getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
                return row -> row[index] == null ? null : !(Boolean) row[index];
            }
        }
        if (node.isA(SqlKind.EQUALS) && args.size() == 2) {
            if (isZero(args.get(1))) return emptyArrayCheck(args.get(0), leftSize);
            if (isZero(args.get(0))) return emptyArrayCheck(args.get(1), leftSize);
        }
        return null;
    }

    private static boolean isZero(RexNode node) {
        return node instanceof RexLiteral && BigDecimal.ZERO.equals(((RexLiteral) node).getValue());
    }

    private static Function<Object[], Boolean> emptyArrayCheck(RexNode node, int leftSize) {
        if (!(node instanceof RexCall)) return null;
        RexCall call = (RexCall) node;
        if (call.getOperator() != SqlStdOperatorTable.CARDINALITY || call.getOperands().size() != 1) return null;
        RexNode array = call.getOperands().get(0);
        if (!isRequestField(array, leftSize) || array.getType().getSqlTypeName() != SqlTypeName.ARRAY) return null;
        int index = ((RexInputRef) array).getIndex();
        return row -> row[index] == null ? null : ((List<?>) row[index]).isEmpty();
    }

    private static boolean isRequestField(RexNode node, int leftSize) {
        return node instanceof RexInputRef && ((RexInputRef) node).getIndex() >= 0
                && ((RexInputRef) node).getIndex() < leftSize;
    }

    /** Converts a LIKE pattern to an anchored regex. A dangling escape is literal only when allowed. */
    public static String likeToRegex(String pattern, Character escape, boolean literalTrailingEscape) {
        if (pattern == null) {
            return null;
        }
        StringBuilder regex = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (escape != null && c == escape) {
                if (i + 1 < pattern.length()) {
                    c = pattern.charAt(++i);
                } else if (!literalTrailingEscape) {
                    return null;
                }
            } else if (c == '%') {
                regex.append(".*");
                continue;
            } else if (c == '_') {
                regex.append('.');
                continue;
            }
            if ("\\.^$|?*+()[]{}".indexOf(c) >= 0) {
                regex.append('\\');
            }
            regex.append(c);
        }
        return regex.append('$').toString();
    }

    public static boolean isPointRange(Range<?> range) {
        return range.hasLowerBound() && range.hasUpperBound()
                && range.lowerBoundType() == BoundType.CLOSED
                && range.upperBoundType() == BoundType.CLOSED
                && range.lowerEndpoint().equals(range.upperEndpoint());
    }

    /** Returns the literal from a single key equality, or null if no such value can be extracted. */
    public static Object extractPrimaryKeyValue(List<RexNode> filters, int primaryKeyIndex) {
        if (filters == null || filters.size() != 1 || primaryKeyIndex < 0) {
            return null;
        }
        return extractPrimaryKeyValue(filters.get(0), primaryKeyIndex);
    }

    private static Object extractPrimaryKeyValue(RexNode filter, int primaryKeyIndex) {
        if (!filter.isA(SqlKind.EQUALS)) {
            return null;
        }
        RexCall call = (RexCall) filter;
        Object value = extractPrimaryKeyValue(
                call.getOperands().get(0), call.getOperands().get(1), primaryKeyIndex);
        return value != null ? value : extractPrimaryKeyValue(
                call.getOperands().get(1), call.getOperands().get(0), primaryKeyIndex);
    }

    private static Object extractPrimaryKeyValue(
            RexNode field, RexNode value, int primaryKeyIndex) {
        if (!(value instanceof RexLiteral)) {
            return null;
        }
        field = stripWideningVarcharCasts(field);
        return field instanceof RexInputRef && ((RexInputRef) field).getIndex() == primaryKeyIndex
                ? ((RexLiteral) value).getValue2() : null;
    }

    /** Remove only value-preserving VARCHAR casts from a connector predicate or lookup key. */
    public static RexNode stripWideningVarcharCasts(RexNode node) {
        return node.accept(STRIP_VARCHAR_CASTS);
    }

    private static final RexShuttle STRIP_VARCHAR_CASTS = new RexShuttle() {
        @Override
        public RexNode visitCall(RexCall call) {
            if (call.isA(SqlKind.CAST)) {
                RexNode input = call.getOperands().get(0);
                if (isWideningVarcharCast(input.getType(), call.getType())) {
                    return input.accept(this);
                }
            }
            return super.visitCall(call);
        }
    };

    private static boolean isWideningVarcharCast(RelDataType from, RelDataType to) {
        return from.getSqlTypeName() == SqlTypeName.VARCHAR && to.getSqlTypeName() == SqlTypeName.VARCHAR
                && SqlTypeUtil.comparePrecision(from.getPrecision(), to.getPrecision()) <= 0
                && Objects.equals(from.getCharset(), to.getCharset())
                && Objects.equals(from.getCollation(), to.getCollation());
    }

    /**
     * Selects at most one key equality for a candidate lookup. The caller must still
     * evaluate the full predicate on the candidate rows.
     */
    public static List<RexNode> getPrimaryKeyFilters(List<RexNode> filters, int primaryKeyIndex) {
        if (filters == null || primaryKeyIndex < 0) {
            return Collections.emptyList();
        }
        for (RexNode filter : filters) {
            if (extractPrimaryKeyValue(filter, primaryKeyIndex) != null) {
                return Collections.singletonList(filter);
            }
            if (filter.isA(SqlKind.AND)) {
                List<RexNode> nested = getPrimaryKeyFilters(
                        ((RexCall) filter).getOperands(), primaryKeyIndex);
                if (!nested.isEmpty()) {
                    return nested;
                }
            }
        }
        return Collections.emptyList();
    }
}
