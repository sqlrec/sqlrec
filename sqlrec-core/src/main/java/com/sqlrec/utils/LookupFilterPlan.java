package com.sqlrec.utils;

import com.sqlrec.common.schema.BoundFilter;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Compiles join expressions once. Only right fields and bound values reach the connector. */
public final class LookupFilterPlan {
    public static final LookupFilterPlan EMPTY = new LookupFilterPlan(null, 0, List.of());

    private final RexNode original;
    private final RexNode condition;
    private final List<RexCall> scores;
    private final List<RexNode> computed;
    private final int[] slots;
    private final boolean hasGuards;

    public LookupFilterPlan(RexNode original, int leftSize, List<RexCall> scores) {
        this.original = original;
        // Share slots across WHERE and scoring. Never retain unrelated request data in a BoundFilter.
        Map<RexNode, Integer> parameters = new LinkedHashMap<>();
        var rewrite = new RexShuttle() {
            boolean guards;

            private RexNode parameter(RexNode node) {
                guards |= node.getType().getSqlTypeName() == SqlTypeName.BOOLEAN;
                return new RexDynamicParam(node.getType(), parameters.computeIfAbsent(node, key -> parameters.size()));
            }

            @Override public RexNode visitInputRef(RexInputRef ref) {
                int index = ref.getIndex();
                return index < leftSize ? parameter(ref)
                        : new RexInputRef(index - leftSize, ref.getType());
            }

            @Override public RexNode visitCall(RexCall call) {
                if (!call.getOperator().isDeterministic() || call.getOperator().isDynamicFunction()) {
                    throw new IllegalArgumentException("Non-deterministic lookup expression: " + call);
                }
                if (requestOnly(call, leftSize) && !BoundFilter.isValue(call)) {
                    return parameter(call);
                }
                return super.visitCall(call);
            }

            @Override public RexNode visitDynamicParam(RexDynamicParam param) {
                throw new IllegalArgumentException("Unbound lookup parameter: " + param);
            }

            @Override public RexNode visitOver(RexOver over) {
                throw new IllegalArgumentException("Window function in lookup filter: " + over);
            }

            @Override public RexNode visitSubQuery(RexSubQuery query) {
                throw new IllegalArgumentException("Subquery in lookup filter: " + query);
            }
        };
        condition = original == null ? null : original.accept(rewrite);
        hasGuards = rewrite.guards;
        this.scores = scores.stream().map(score -> {
            if (!(score.accept(rewrite) instanceof RexCall match)) {
                throw new IllegalArgumentException("Text scoring requires a document column");
            }
            return match;
        }).toList();
        List<RexNode> extra = new ArrayList<>();
        slots = new int[parameters.size()];
        parameters.forEach((node, slot) -> {
            if (node instanceof RexInputRef ref) {
                slots[slot] = ref.getIndex();
            } else {
                slots[slot] = leftSize + extra.size();
                extra.add(node);
            }
        });
        computed = List.copyOf(extra);
    }

    private static boolean requestOnly(RexNode node, int leftSize) {
        if (node instanceof RexInputRef ref) return ref.getIndex() < leftSize;
        if (node instanceof RexLiteral) return true;
        return node instanceof RexCall call && !(call instanceof RexOver || call instanceof RexSubQuery)
                && call.getOperator().isDeterministic() && !call.getOperator().isDynamicFunction()
                && call.getOperands().stream().allMatch(child -> requestOnly(child, leftSize));
    }

    public RexNode original() { return original; }
    public RexNode condition() { return condition; }
    public List<RexCall> scores() { return scores; }
    public int extraCount() { return computed.size(); }

    public RelNode project(RelNode left) {
        if (computed.isEmpty()) return left;
        List<RexNode> fields = new ArrayList<>();
        List<String> names = new ArrayList<>(left.getRowType().getFieldNames());
        for (var field : left.getRowType().getFieldList()) {
            fields.add(new RexInputRef(field.getIndex(), field.getType()));
        }
        fields.addAll(computed);
        for (int i = 0; i < computed.size(); i++) names.add("$lookup" + i);
        return LogicalProject.create(left, List.of(), fields, names);
    }

    public BoundFilter bind(Object[] row) {
        if (condition == null && scores.isEmpty()) return BoundFilter.ALL;
        Object[] values = new Object[slots.length];
        for (int i = 0; i < slots.length; i++) values[i] = row[slots[i]];
        RexNode bound = hasGuards ? simplify(condition, values, false) : condition;
        if (bound instanceof RexLiteral && bound.isAlwaysTrue()) {
            return scores.isEmpty() ? BoundFilter.ALL : new BoundFilter(null, values);
        }
        return new BoundFilter(bound, values);
    }

    private static final RexBuilder BUILDER = new RexBuilder(new JavaTypeFactoryImpl());
    private static final RexLiteral TRUE = BUILDER.makeLiteral(true);
    private static final RexLiteral FALSE = BUILDER.makeLiteral(false);

    // Only descend into boolean connectives. A parameter in a comparison remains a value.
    // WHERE needs TRUE, or FALSE below an odd number of NOTs. UNKNOWN satisfies neither.
    private static RexNode simplify(RexNode node, Object[] row, boolean negated) {
        if (node instanceof RexDynamicParam param) {
            Object value = row[param.getIndex()];
            boolean truth = value == null ? negated : (Boolean) value;
            return truth ? TRUE : FALSE;
        }
        if (node instanceof RexLiteral literal) {
            boolean truth = literal.isNull() ? negated : literal.isAlwaysTrue();
            return truth ? TRUE : FALSE;
        }
        if (!(node instanceof RexCall call)) return node;
        List<RexNode> args = call.getOperands();
        if (call.isA(SqlKind.NOT)) {
            RexNode child = simplify(args.get(0), row, !negated);
            if (child == TRUE) return FALSE;
            if (child == FALSE) return TRUE;
            return child == args.get(0) ? call : BUILDER.makeCall(call.getOperator(), child);
        }
        boolean and = call.isA(SqlKind.AND);
        if (!and && !call.isA(SqlKind.OR)) return node;
        List<RexNode> remaining = new ArrayList<>();
        for (RexNode child : args) {
            RexNode result = simplify(child, row, negated);
            if (result == (and ? FALSE : TRUE)) return result;
            if (result != (and ? TRUE : FALSE)) remaining.add(result);
        }
        if (remaining.isEmpty()) return and ? TRUE : FALSE;
        if (remaining.size() == 1) return remaining.getFirst();
        // Removing a nullable request predicate can make the remaining expression non-nullable.
        return remaining.equals(args) ? call : BUILDER.makeCall(call.getOperator(), remaining);
    }
}
