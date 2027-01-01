package com.sqlrec.common.schema;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.Objects;
import java.util.stream.Collectors;

/** A lookup predicate with right-table field ordinals and typed, per-request parameters. */
public final class BoundFilter {
    public static final BoundFilter ALL = new BoundFilter(null, new Object[0]);

    private final RexNode condition;
    private final Object[] parameters;

    public BoundFilter(RexNode condition, Object[] parameters) {
        this.condition = condition;
        this.parameters = Objects.requireNonNull(parameters, "parameters");
    }

    /** Null means unrestricted. Text score calls share this filter's parameters. */
    public RexNode getCondition() {
        return condition;
    }

    /** A constant FALSE or UNKNOWN cannot pass WHERE. */
    public boolean matchesNothing() {
        return condition instanceof RexLiteral && !condition.isAlwaysTrue();
    }

    public static boolean isValue(RexNode node) {
        return node instanceof RexLiteral || node instanceof RexDynamicParam
                || node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                && ((RexCall) node).getOperands().stream().allMatch(BoundFilter::isValue);
    }

    /** Arrays supplied by callers stay intact, even for large exclusion lists. */
    public Object value(RexNode node) {
        if (node instanceof RexDynamicParam) {
            return parameters[((RexDynamicParam) node).getIndex()];
        }
        if (node instanceof RexLiteral) {
            RexLiteral literal = (RexLiteral) node;
            if (SqlTypeName.CHAR_TYPES.contains(literal.getType().getSqlTypeName())) {
                return literal.getValueAs(String.class);
            }
            return literal.getValue3();
        }
        if (node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            return ((RexCall) node).getOperands().stream().map(this::value).collect(Collectors.toList());
        }
        throw new IllegalArgumentException("Expected a lookup parameter or literal: " + node);
    }
}
