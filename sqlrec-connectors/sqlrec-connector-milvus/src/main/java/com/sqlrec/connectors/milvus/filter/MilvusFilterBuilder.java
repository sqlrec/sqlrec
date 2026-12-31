package com.sqlrec.connectors.milvus.filter;

import com.google.common.collect.Range;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.FilterUtils;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Translates Calcite predicates to Milvus filter expressions. */
public final class MilvusFilterBuilder {
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Set<String> ARRAY_OPERATORS = new HashSet<>(Arrays.asList(
            "array_contains", "array_contains_all", "array_contains_any"));

    private MilvusFilterBuilder() {
    }

    /** Builds a non-empty predicate that matches every row in a Milvus collection. */
    public static String buildMatchAllFilter(List<FieldSchema> fields, Integer primaryKeyIndex) {
        if (fields == null || primaryKeyIndex == null
                || primaryKeyIndex < 0 || primaryKeyIndex >= fields.size()) {
            throw new IllegalArgumentException("Invalid Milvus primary key index: " + primaryKeyIndex);
        }
        // Milvus primary-key fields are never nullable.
        return identifier(fields.get(primaryKeyIndex).getName()) + " IS NOT NULL";
    }

    /** Builds a filter for a regular Milvus query. */
    public static String buildScanFilter(List<RexNode> filters, List<FieldSchema> fields) {
        if (filters == null || filters.isEmpty()) {
            return "";
        }
        if (filters.size() == 1) {
            return buildScanFilter(filters.get(0), fields);
        }
        return filters.stream().map(filter -> parenthesize(buildScanFilter(filter, fields)))
                .collect(Collectors.joining(" AND "));
    }

    private static UnsupportedOperationException unsupported(RexNode node) {
        return new UnsupportedOperationException("Unsupported Milvus scan filter: " + node);
    }

    private static String buildScanFilter(RexNode node, List<FieldSchema> fields) {
        // Calcite simplifies "flag = TRUE" to a bare input reference.
        if (node instanceof RexInputRef && node.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            return scanOperand(node, fields) + " == true";
        }
        if (!(node instanceof RexCall)) {
            throw unsupported(node);
        }
        RexCall call = (RexCall) node;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            String delimiter = call.isA(SqlKind.AND) ? " AND " : " OR ";
            return call.getOperands().stream()
                    .map(operand -> parenthesize(buildScanFilter(operand, fields)))
                    .collect(Collectors.joining(delimiter));
        }
        String operator = call.getOperator().getName();
        if (isArrayOperator(operator)) {
            return buildScanArray(call, fields);
        }
        if (call.isA(SqlKind.SEARCH)) {
            return buildSearch(call, fields);
        }
        if (call.isA(SqlKind.LIKE)) {
            return buildLike(call, fields);
        }
        if (call.isA(SqlKind.IS_NULL) || call.isA(SqlKind.IS_NOT_NULL)) {
            if (call.getOperands().size() != 1
                    || !(call.getOperands().get(0) instanceof RexInputRef)) {
                throw unsupported(call);
            }
            String operand = scanOperand(call.getOperands().get(0), fields);
            return operand + (call.isA(SqlKind.IS_NULL) ? " IS NULL" : " IS NOT NULL");
        }
        if (call.getOperands().size() != 2 || !isComparison(call.getKind())) {
            throw unsupported(call);
        }
        String first = scanOperand(call.getOperands().get(0), fields);
        String second = scanOperand(call.getOperands().get(1), fields);
        return first + " " + operator(operator) + " " + second;
    }

    private static String buildScanArray(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)) {
            throw unsupported(call);
        }
        RexNode valueNode = call.getOperands().get(1);
        if (requiresArrayArgument(call.getOperator().getName())
                && !valueNode.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                && (!(valueNode instanceof RexLiteral)
                        || !(((RexLiteral) valueNode).getValue() instanceof List))) {
            throw unsupported(call);
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        String value = scanConstant(valueNode);
        return call.getOperator().getName().toLowerCase(Locale.ROOT)
                + "(" + field + ", " + value + ")";
    }

    private static String scanConstant(RexNode node) {
        if (node instanceof RexLiteral) {
            return formatValue(((RexLiteral) node).getValue());
        }
        if (node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            return renderArray((RexCall) node, MilvusFilterBuilder::scanConstant);
        }
        throw unsupported(node);
    }

    private static String buildLike(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2 || !"LIKE".equalsIgnoreCase(call.getOperator().getName())
                || !(call.getOperands().get(0) instanceof RexInputRef)
                || !(call.getOperands().get(1) instanceof RexLiteral)) {
            throw unsupported(call);
        }
        Object pattern = ((RexLiteral) call.getOperands().get(1)).getValue();
        if (!(pattern instanceof NlsString) && !(pattern instanceof String)) {
            throw unsupported(call);
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        String value = scanOperand(call.getOperands().get(1), fields);
        return field + " like " + value;
    }

    private static String buildSearch(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)
                || !(call.getOperands().get(1) instanceof RexLiteral)) {
            throw unsupported(call);
        }
        Sarg<?> sarg = ((RexLiteral) call.getOperands().get(1)).getValueAs(Sarg.class);
        if (sarg == null) {
            throw unsupported(call);
        }
        // Keep compact IN lists, but expand ranges (including holes) into ordinary comparisons.
        if (sarg.nullAs == RexUnknownAs.TRUE || (!sarg.isPoints() && !sarg.isComplementedPoints())) {
            RexNode expanded = RexUtil.expandSearch(new RexBuilder(new JavaTypeFactoryImpl()), null, call);
            return buildScanFilter(expanded, fields);
        }
        List<String> values = new ArrayList<>();
        Iterable<? extends Range<?>> ranges = sarg.isComplementedPoints()
                ? sarg.rangeSet.complement().asRanges()
                : sarg.rangeSet.asRanges();
        for (Range<?> range : ranges) {
            if (!FilterUtils.isPointRange(range)) {
                throw unsupported(call);
            }
            values.add(formatValue(range.lowerEndpoint()));
        }
        if (values.isEmpty()) {
            return "false";
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        return field + (sarg.isComplementedPoints() ? " NOT IN [" : " IN [")
                + String.join(", ", values) + "]";
    }

    private static String scanOperand(RexNode node, List<FieldSchema> fields) {
        if (node instanceof RexInputRef) {
            int index = ((RexInputRef) node).getIndex();
            if (index < 0 || index >= fields.size()) {
                throw unsupported(node);
            }
            return identifier(fields.get(index).getName());
        }
        if (node.isA(SqlKind.PLUS)) {
            List<RexNode> args = ((RexCall) node).getOperands();
            if (args.get(0) instanceof RexInputRef && args.get(1) instanceof RexLiteral
                    && SqlTypeName.NUMERIC_TYPES.contains(node.getType().getSqlTypeName())) {
                return scanOperand(args.get(0), fields) + " + " + scanConstant(args.get(1));
            }
        }
        return scanConstant(node);
    }

    /**
     * Resolves a supplied vector filter against the current left row.
     * Null means no candidate can match. An empty string means no filter is needed.
     * Unsupported predicates throw instead of producing a partial filter.
     */
    public static String buildJoinFilter(
            RexNode condition, Object[] leftRow, List<String> rightFieldNames) {
        int leftSize = leftRow == null ? 0 : leftRow.length;
        if (!supportsJoinFilter(condition, leftSize, rightFieldNames.size())) {
            throw new IllegalArgumentException("Unsupported Milvus vector filter: " + condition);
        }
        rightFieldNames.forEach(MilvusFilterBuilder::identifier);
        return renderJoinFilter(condition, leftRow, leftSize, rightFieldNames);
    }

    private static String renderJoinFilter(
            RexNode node, Object[] leftRow, int leftSize, List<String> rightFields) {
        var request = FilterUtils.requestPredicate(node, leftSize);
        if (request != null) return Boolean.TRUE.equals(request.apply(leftRow)) ? "" : null;
        if (node instanceof RexInputRef) {
            return joinOperand(node, leftRow, leftSize, rightFields) + " == true";
        }
        RexCall call = (RexCall) node;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            boolean and = call.isA(SqlKind.AND);
            List<String> expressions = new ArrayList<>();
            for (RexNode operand : call.getOperands()) {
                String expression = renderJoinFilter(operand, leftRow, leftSize, rightFields);
                // WHERE accepts only TRUE. An UNKNOWN branch cannot help an OR,
                // and an AND containing it can never match.
                if (expression == null) {
                    if (and) return null;
                } else if (expression.isEmpty()) {
                    if (!and) return "";
                } else {
                    expressions.add(expression);
                }
            }
            if (expressions.isEmpty()) {
                return and ? "" : null;
            }
            if (expressions.size() == 1) {
                return expressions.get(0);
            }
            return parenthesize(String.join(and ? " and " : " or ", expressions));
        }
        RexNode first = call.getOperands().get(0);
        if (call.isA(SqlKind.IS_NULL) || call.isA(SqlKind.IS_NOT_NULL)) {
            return joinOperand(first, leftRow, leftSize, rightFields)
                    + (call.isA(SqlKind.IS_NULL) ? " IS NULL" : " IS NOT NULL");
        }
        if (call.isA(SqlKind.NOT)) {
            if (first instanceof RexInputRef) {
                return joinOperand(first, leftRow, leftSize, rightFields) + " == false";
            }
            return renderMembership((RexCall) first, leftRow, leftSize, rightFields, true);
        }
        if (isArrayOperator(call.getOperator().getName())) {
            if (isRightField(first, leftSize, rightFields.size())) {
                return renderJoinArray(call, leftRow, leftSize, rightFields);
            }
            return renderMembership(call, leftRow, leftSize, rightFields, false);
        }
        RexNode second = call.getOperands().get(1);
        String op = call.isA(SqlKind.LIKE) ? "like" : operator(call.getOperator().getName());
        String firstSql = joinOperand(first, leftRow, leftSize, rightFields);
        String secondSql = joinOperand(second, leftRow, leftSize, rightFields);
        if (firstSql == null || secondSql == null) {
            return null;
        }
        if (first instanceof RexInputRef && ((RexInputRef) first).getIndex() < leftSize) {
            return secondSql + " " + reverse(op) + " " + firstSql;
        }
        return firstSql + " " + op + " " + secondSql;
    }

    private static String parenthesize(String expression) {
        return "(" + expression + ")";
    }

    private static String renderArray(RexCall array, Function<RexNode, String> renderElement) {
        return array.getOperands().stream().map(renderElement).collect(Collectors.joining(", ", "[", "]"));
    }

    private static String renderJoinArray(
            RexCall call, Object[] leftRow, int leftSize, List<String> rightFields) {
        int arrayIndex = ((RexInputRef) call.getOperands().get(0)).getIndex();
        RexNode valueNode = call.getOperands().get(1);
        String operatorName = call.getOperator().getName();
        Object value = resolveJoinValue(valueNode, leftRow);
        if (value == null) return null;
        if (requiresArrayArgument(operatorName) && !(value instanceof List)) {
            throw new IllegalArgumentException(operatorName + " expects an array in the Milvus vector filter");
        }
        return operatorName.toUpperCase(Locale.ROOT) + "("
                + rightField(rightFields, arrayIndex - leftSize) + ", " + formatValue(value) + ")";
    }

    private static String renderMembership(
            RexCall contains, Object[] leftRow, int leftSize, List<String> rightFields, boolean negated) {
        RexNode array = contains.getOperands().get(0);
        Object input = resolveJoinValue(array, leftRow);
        if (input == null) return null;
        if (!(input instanceof List)) throw new IllegalArgumentException("array_contains expects an array");
        String field = joinOperand(contains.getOperands().get(1), leftRow, leftSize, rightFields);
        // SQLRec ignores NULL array elements. A NULL field value still yields UNKNOWN,
        // even for an empty array, so both forms must filter out NULL field values.
        String values = ((List<?>) input).stream().filter(Objects::nonNull).distinct()
                .map(MilvusFilterBuilder::formatValue).collect(Collectors.joining(", "));
        if (values.isEmpty()) return negated ? field + " IS NOT NULL" : null;
        return field + (negated ? " NOT IN [" : " IN [") + values + "]";
    }

    private static String joinOperand(RexNode node, Object[] leftRow, int leftSize, List<String> rightFields) {
        if (node instanceof RexInputRef) {
            int field = ((RexInputRef) node).getIndex();
            if (field >= leftSize) {
                return rightField(rightFields, field - leftSize);
            }
        }
        Object value = resolveJoinValue(node, leftRow);
        return value == null ? null : formatValue(value);
    }

    private static Object resolveJoinValue(RexNode node, Object[] leftRow) {
        if (node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            return ((RexCall) node).getOperands().stream()
                    .map(v -> resolveJoinValue(v, leftRow)).collect(Collectors.toList());
        }
        return node instanceof RexLiteral
                ? ((RexLiteral) node).getValue()
                : leftRow[((RexInputRef) node).getIndex()];
    }

    /** Returns true only when the complete join predicate can be evaluated by Milvus. */
    public static boolean supportsJoinFilter(
            RexNode condition, int leftFieldCount, int rightFieldCount) {
        if (leftFieldCount < 0 || rightFieldCount < 0) return false;
        if (FilterUtils.requestPredicate(condition, leftFieldCount) != null) return true;
        if (isRightField(condition, leftFieldCount, rightFieldCount)) {
            return condition.getType().getSqlTypeName() == SqlTypeName.BOOLEAN;
        }
        if (!(condition instanceof RexCall)) return false;
        RexCall call = (RexCall) condition;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            return !call.getOperands().isEmpty() && call.getOperands().stream().allMatch(
                    operand -> supportsJoinFilter(operand, leftFieldCount, rightFieldCount));
        }
        if (call.getOperands().isEmpty()) return false;
        RexNode operand = call.getOperands().get(0);
        if (call.isA(SqlKind.NOT)) {
            return operand instanceof RexInputRef
                    ? supportsJoinFilter(operand, leftFieldCount, rightFieldCount)
                    : operand instanceof RexCall && supportsMembership((RexCall) operand, leftFieldCount, rightFieldCount);
        }
        if (call.isA(SqlKind.IS_NULL) || call.isA(SqlKind.IS_NOT_NULL)) {
            return isRightField(operand, leftFieldCount, rightFieldCount);
        }
        if (call.isA(SqlKind.LIKE)) {
            return "LIKE".equalsIgnoreCase(call.getOperator().getName()) && call.getOperands().size() == 2
                    && isRightField(operand, leftFieldCount, rightFieldCount)
                    && isParameter(call.getOperands().get(1), leftFieldCount);
        }
        if (isArrayOperator(call.getOperator().getName())) {
            return isRightField(operand, leftFieldCount, rightFieldCount)
                    ? supportsJoinArray(call, leftFieldCount)
                    : supportsMembership(call, leftFieldCount, rightFieldCount);
        }
        if (!isComparison(call.getKind()) || call.getOperands().size() != 2) {
            return false;
        }
        RexNode other = call.getOperands().get(1);
        boolean rightFirst = isRightField(operand, leftFieldCount, rightFieldCount);
        boolean rightSecond = isRightField(other, leftFieldCount, rightFieldCount);
        return rightFirst && (rightSecond || isParameter(other, leftFieldCount))
                || rightSecond && isParameter(operand, leftFieldCount);
    }

    private static boolean isRightField(RexNode node, int leftCount, int rightCount) {
        if (!(node instanceof RexInputRef)) return false;
        int index = ((RexInputRef) node).getIndex();
        return index >= leftCount && index < leftCount + rightCount;
    }

    private static boolean isParameter(RexNode node, int leftCount) {
        if (node instanceof RexLiteral) return true;
        if (!(node instanceof RexInputRef)) return false;
        int index = ((RexInputRef) node).getIndex();
        return index >= 0 && index < leftCount;
    }

    private static boolean isArrayParameter(RexNode node, int leftCount) {
        return node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                ? ((RexCall) node).getOperands().stream().allMatch(v -> isParameter(v, leftCount))
                : node.getType().getSqlTypeName() == SqlTypeName.ARRAY && isParameter(node, leftCount);
    }

    // array_contains(request.ids, item.id) translates to membership, unlike a document array field.
    private static boolean supportsMembership(RexCall contains, int leftCount, int rightCount) {
        if (!"array_contains".equalsIgnoreCase(contains.getOperator().getName())
                || contains.getOperands().size() != 2) return false;
        RexNode array = contains.getOperands().get(0);
        RexNode field = contains.getOperands().get(1);
        if (!isArrayParameter(array, leftCount) || !isRightField(field, leftCount, rightCount)) return false;
        SqlTypeName elementType = array.getType().getComponentType().getSqlTypeName();
        SqlTypeName fieldType = field.getType().getSqlTypeName();
        return (SqlTypeName.INT_TYPES.contains(elementType) && SqlTypeName.INT_TYPES.contains(fieldType))
                || (SqlTypeName.CHAR_TYPES.contains(elementType) && SqlTypeName.CHAR_TYPES.contains(fieldType));
    }

    private static boolean supportsJoinArray(RexCall call, int leftCount) {
        if (call.getOperands().size() != 2) return false;
        RexNode value = call.getOperands().get(1);
        return requiresArrayArgument(call.getOperator().getName())
                ? isArrayParameter(value, leftCount) : isParameter(value, leftCount);
    }

    private static boolean isArrayOperator(String operator) {
        return operator != null && ARRAY_OPERATORS.contains(operator.toLowerCase(Locale.ROOT));
    }

    private static boolean requiresArrayArgument(String operator) {
        return operator != null
                && !"array_contains".equals(operator.toLowerCase(Locale.ROOT));
    }

    private static boolean isComparison(SqlKind kind) {
        return kind == SqlKind.EQUALS || kind == SqlKind.NOT_EQUALS
                || kind == SqlKind.GREATER_THAN || kind == SqlKind.GREATER_THAN_OR_EQUAL
                || kind == SqlKind.LESS_THAN || kind == SqlKind.LESS_THAN_OR_EQUAL;
    }

    private static String rightField(List<String> fields, int index) {
        return identifier(fields.get(index));
    }

    private static String identifier(String name) {
        if (name == null || !IDENTIFIER.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid Milvus field name: " + name);
        }
        return name;
    }

    private static String formatValue(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof NlsString) {
            return quote(((NlsString) value).getValue());
        }
        if (value instanceof String) {
            return quote((String) value);
        }
        if (value instanceof List) {
            return "[" + ((List<?>) value).stream()
                    .map(MilvusFilterBuilder::formatValue)
                    .collect(Collectors.joining(", ")) + "]";
        }
        return value.toString();
    }

    private static String quote(String value) {
        StringBuilder result = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '\\': result.append("\\\\"); break;
                case '"': result.append("\\\""); break;
                case '\b': result.append("\\b"); break;
                case '\f': result.append("\\f"); break;
                case '\n': result.append("\\n"); break;
                case '\r': result.append("\\r"); break;
                case '\t': result.append("\\t"); break;
                default:
                    if (ch < 0x20) {
                        result.append(String.format(Locale.ROOT, "\\u%04x", (int) ch));
                    } else {
                        result.append(ch);
                    }
            }
        }
        return result.append('"').toString();
    }

    private static String operator(String operator) {
        if ("=".equals(operator)) {
            return "==";
        }
        return "<>".equals(operator) ? "!=" : operator;
    }

    private static String reverse(String operator) {
        switch (operator) {
            case ">": return "<";
            case "<": return ">";
            case ">=": return "<=";
            case "<=": return ">=";
            default: return operator;
        }
    }
}
