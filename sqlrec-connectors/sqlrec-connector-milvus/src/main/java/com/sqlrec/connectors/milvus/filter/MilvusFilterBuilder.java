package com.sqlrec.connectors.milvus.filter;

import com.google.common.collect.Range;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.FilterUtils;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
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
        return joinExpressions(filters, " AND ", filter -> buildScanFilter(filter, fields));
    }

    private static String buildScanFilter(RexNode node, List<FieldSchema> fields) {
        if (!(node instanceof RexCall)) {
            return null;
        }
        RexCall call = (RexCall) node;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            String delimiter = call.isA(SqlKind.AND) ? " AND " : " OR ";
            return joinExpressions(call.getOperands(), delimiter,
                    operand -> parenthesize(buildScanFilter(operand, fields)));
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
                return null;
            }
            String operand = scanOperand(call.getOperands().get(0), fields);
            return operand == null ? null : operand
                    + (call.isA(SqlKind.IS_NULL) ? " IS NULL" : " IS NOT NULL");
        }
        if (call.getOperands().size() != 2 || !isComparison(call.getKind())) {
            return null;
        }
        String first = scanOperand(call.getOperands().get(0), fields);
        String second = scanOperand(call.getOperands().get(1), fields);
        return first == null || second == null ? null
                : first + " " + operator(operator) + " " + second;
    }

    private static String buildScanArray(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)) {
            return null;
        }
        RexNode valueNode = call.getOperands().get(1);
        if (requiresArrayArgument(call.getOperator().getName())
                && !valueNode.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                && (!(valueNode instanceof RexLiteral)
                        || !(((RexLiteral) valueNode).getValue() instanceof List))) {
            return null;
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        String value = scanConstant(valueNode);
        return field == null || value == null ? null
                : call.getOperator().getName().toLowerCase(Locale.ROOT)
                        + "(" + field + ", " + value + ")";
    }

    private static String scanConstant(RexNode node) {
        if (node instanceof RexLiteral) {
            return formatValue(((RexLiteral) node).getValue());
        }
        if (node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            return renderArray((RexCall) node, operand -> operand instanceof RexLiteral
                    ? formatValue(((RexLiteral) operand).getValue()) : null);
        }
        return null;
    }

    private static String buildLike(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)
                || !(call.getOperands().get(1) instanceof RexLiteral)) {
            return null;
        }
        Object pattern = ((RexLiteral) call.getOperands().get(1)).getValue();
        if (!(pattern instanceof NlsString) && !(pattern instanceof String)) {
            return null;
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        String value = scanOperand(call.getOperands().get(1), fields);
        return field == null || value == null ? null : field + " like " + value;
    }

    private static String buildSearch(RexCall call, List<FieldSchema> fields) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)
                || !(call.getOperands().get(1) instanceof RexLiteral)) {
            return null;
        }
        Sarg<?> sarg = ((RexLiteral) call.getOperands().get(1)).getValueAs(Sarg.class);
        if (sarg == null || sarg.nullAs == RexUnknownAs.TRUE
                || (!sarg.isPoints() && !sarg.isComplementedPoints())) {
            return null;
        }
        List<String> values = new ArrayList<>();
        Iterable<? extends Range<?>> ranges = sarg.isComplementedPoints()
                ? sarg.rangeSet.complement().asRanges()
                : sarg.rangeSet.asRanges();
        for (Range<?> range : ranges) {
            if (!FilterUtils.isPointRange(range)) {
                return null;
            }
            values.add(formatValue(range.lowerEndpoint()));
        }
        if (values.isEmpty()) {
            return "false";
        }
        String field = scanOperand(call.getOperands().get(0), fields);
        return field == null ? null : field
                + (sarg.isComplementedPoints() ? " NOT IN [" : " IN [")
                        + String.join(", ", values) + "]";
    }

    private static String scanOperand(RexNode node, List<FieldSchema> fields) {
        if (node instanceof RexInputRef) {
            int index = ((RexInputRef) node).getIndex();
            return index < 0 || index >= fields.size()
                    ? null : identifier(fields.get(index).getName());
        }
        if (node instanceof RexLiteral) {
            return formatValue(((RexLiteral) node).getValue());
        }
        if (node.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            return renderArray((RexCall) node, operand -> scanOperand(operand, fields));
        }
        return null;
    }

    /**
     * Resolves a supplied vector filter against the current left row.
     * A null result means no candidate can satisfy the predicate.
     * Unsupported predicates throw instead of producing a partial filter.
     */
    public static String buildJoinFilter(
            RexNode condition, Object[] leftRow, List<String> rightFieldNames) {
        int leftSize = leftRow == null ? 0 : leftRow.length;
        if (!supportsJoinFilter(condition, leftSize, rightFieldNames.size())) {
            throw new IllegalArgumentException("Unsupported Milvus vector filter: " + condition);
        }
        rightFieldNames.forEach(MilvusFilterBuilder::identifier);
        return renderJoinFilter((RexCall) condition, leftRow, leftSize, rightFieldNames);
    }

    private static String renderJoinFilter(
            RexCall call, Object[] leftRow, int leftSize, List<String> rightFields) {
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            boolean and = call.isA(SqlKind.AND);
            List<String> expressions = new ArrayList<>();
            for (RexNode operand : call.getOperands()) {
                String expression = renderJoinFilter((RexCall) operand, leftRow, leftSize, rightFields);
                // WHERE accepts only TRUE. An UNKNOWN branch cannot help an OR,
                // and an AND containing it can never match.
                if (expression != null) {
                    expressions.add(expression);
                } else if (and) {
                    return null;
                }
            }
            if (expressions.isEmpty()) {
                return null;
            }
            if (expressions.size() == 1) {
                return expressions.get(0);
            }
            return parenthesize(String.join(and ? " and " : " or ", expressions));
        }
        if (call.isA(SqlKind.NOT)) {
            return renderArrayExclusion((RexCall) call.getOperands().get(0), leftRow, leftSize, rightFields);
        }
        if (isArrayOperator(call.getOperator().getName())) {
            return renderJoinArray(call, leftRow, leftSize, rightFields);
        }
        RexNode first = call.getOperands().get(0);
        RexNode second = call.getOperands().get(1);
        String op = operator(call.getOperator().getName());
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

    private static String joinExpressions(
            List<RexNode> nodes, String delimiter, Function<RexNode, String> translate) {
        List<String> expressions = new ArrayList<>(nodes.size());
        for (RexNode node : nodes) {
            String expression = translate.apply(node);
            if (expression == null) {
                return null;
            }
            expressions.add(expression);
        }
        return String.join(delimiter, expressions);
    }

    private static String parenthesize(String expression) {
        return expression == null ? null : "(" + expression + ")";
    }

    private static String renderArray(RexCall array, Function<RexNode, String> renderElement) {
        String elements = joinExpressions(array.getOperands(), ", ", renderElement);
        return elements == null ? null : "[" + elements + "]";
    }

    private static String renderJoinArray(
            RexCall call, Object[] leftRow, int leftSize, List<String> rightFields) {
        int arrayIndex = ((RexInputRef) call.getOperands().get(0)).getIndex();
        RexNode valueNode = call.getOperands().get(1);
        String operatorName = call.getOperator().getName();
        String value;
        if (valueNode.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            value = renderArray((RexCall) valueNode, element -> formatValue(resolveJoinValue(element, leftRow)));
        } else {
            Object resolved = resolveJoinValue(valueNode, leftRow);
            if (resolved == null) {
                return null;
            }
            if (requiresArrayArgument(operatorName) && !(resolved instanceof List)) {
                throw new IllegalArgumentException(operatorName + " expects an array in the Milvus vector filter");
            }
            value = formatValue(resolved);
        }
        return operatorName.toUpperCase(Locale.ROOT) + "("
                + rightField(rightFields, arrayIndex - leftSize) + ", " + value + ")";
    }

    private static String renderArrayExclusion(
            RexCall contains, Object[] leftRow, int leftSize, List<String> rightFields) {
        List<?> excludedValues = (List<?>) resolveJoinValue(contains.getOperands().get(0), leftRow);
        if (excludedValues == null) {
            return null;
        }
        String field = joinOperand(contains.getOperands().get(1), leftRow, leftSize, rightFields);
        // SQLRec ignores NULL array elements. A NULL field value still yields UNKNOWN,
        // even for an empty array, so both forms must filter out NULL field values.
        String values = excludedValues.stream().filter(Objects::nonNull).distinct()
                .map(MilvusFilterBuilder::formatValue).collect(Collectors.joining(", "));
        return values.isEmpty() ? field + " IS NOT NULL" : field + " NOT IN [" + values + "]";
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
        return node instanceof RexLiteral
                ? ((RexLiteral) node).getValue()
                : leftRow[((RexInputRef) node).getIndex()];
    }

    /** Returns true only when the complete join predicate can be evaluated by Milvus. */
    public static boolean supportsJoinFilter(
            RexNode condition, int leftFieldCount, int rightFieldCount) {
        if (!(condition instanceof RexCall) || leftFieldCount < 0 || rightFieldCount < 0) {
            return false;
        }
        RexCall call = (RexCall) condition;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            return !call.getOperands().isEmpty() && call.getOperands().stream().allMatch(
                    operand -> supportsJoinFilter(operand, leftFieldCount, rightFieldCount));
        }
        if (call.isA(SqlKind.NOT)) {
            return supportsArrayExclusion(call, leftFieldCount, rightFieldCount);
        }
        if (isArrayOperator(call.getOperator().getName())) {
            return supportsJoinArray(call, leftFieldCount, rightFieldCount);
        }
        if (!isComparison(call.getKind()) || call.getOperands().size() != 2) {
            return false;
        }
        RexNode first = call.getOperands().get(0);
        RexNode second = call.getOperands().get(1);
        if (first instanceof RexInputRef && second instanceof RexInputRef) {
            int firstIndex = ((RexInputRef) first).getIndex();
            int secondIndex = ((RexInputRef) second).getIndex();
            return validInput(firstIndex, leftFieldCount, rightFieldCount)
                    && validInput(secondIndex, leftFieldCount, rightFieldCount)
                    && (firstIndex >= leftFieldCount || secondIndex >= leftFieldCount);
        }
        if (first instanceof RexInputRef && second instanceof RexLiteral) {
            return rightInput(((RexInputRef) first).getIndex(), leftFieldCount, rightFieldCount);
        }
        return first instanceof RexLiteral && second instanceof RexInputRef
                && rightInput(((RexInputRef) second).getIndex(), leftFieldCount, rightFieldCount);
    }

    private static boolean supportsArrayExclusion(RexCall not, int leftFieldCount, int rightFieldCount) {
        if (not.getOperands().size() != 1 || !(not.getOperands().get(0) instanceof RexCall)) {
            return false;
        }
        RexCall contains = (RexCall) not.getOperands().get(0);
        if (!"array_contains".equalsIgnoreCase(contains.getOperator().getName())
                || contains.getOperands().size() != 2
                || !(contains.getOperands().get(0) instanceof RexInputRef)
                || !(contains.getOperands().get(1) instanceof RexInputRef)) {
            return false;
        }
        RexInputRef array = (RexInputRef) contains.getOperands().get(0);
        RexInputRef field = (RexInputRef) contains.getOperands().get(1);
        if (array.getIndex() < 0 || array.getIndex() >= leftFieldCount
                || !rightInput(field.getIndex(), leftFieldCount, rightFieldCount)
                || array.getType().getSqlTypeName() != SqlTypeName.ARRAY) {
            return false;
        }
        SqlTypeName elementType = array.getType().getComponentType().getSqlTypeName();
        SqlTypeName fieldType = field.getType().getSqlTypeName();
        return (SqlTypeName.INT_TYPES.contains(elementType) && SqlTypeName.INT_TYPES.contains(fieldType))
                || (SqlTypeName.CHAR_TYPES.contains(elementType) && SqlTypeName.CHAR_TYPES.contains(fieldType));
    }

    private static boolean supportsJoinArray(
            RexCall call, int leftFieldCount, int rightFieldCount) {
        if (call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef)
                || !rightInput(((RexInputRef) call.getOperands().get(0)).getIndex(),
                        leftFieldCount, rightFieldCount)) {
            return false;
        }
        RexNode value = call.getOperands().get(1);
        if (requiresArrayArgument(call.getOperator().getName())
                && !value.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                && value.getType().getSqlTypeName() != SqlTypeName.ARRAY) {
            return false;
        }
        if (value instanceof RexLiteral) {
            return true;
        }
        if (value instanceof RexInputRef) {
            int index = ((RexInputRef) value).getIndex();
            return index >= 0 && index < leftFieldCount;
        }
        return value.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR)
                && ((RexCall) value).getOperands().stream().allMatch(element ->
                        element instanceof RexLiteral || element instanceof RexInputRef
                                && ((RexInputRef) element).getIndex() >= 0
                                && ((RexInputRef) element).getIndex() < leftFieldCount);
    }

    private static boolean isArrayOperator(String operator) {
        return operator != null && ARRAY_OPERATORS.contains(operator.toLowerCase(Locale.ROOT));
    }

    private static boolean requiresArrayArgument(String operator) {
        return operator != null
                && !"array_contains".equals(operator.toLowerCase(Locale.ROOT));
    }

    private static boolean validInput(int index, int leftCount, int rightCount) {
        return index >= 0 && index < leftCount + rightCount;
    }

    private static boolean rightInput(int index, int leftCount, int rightCount) {
        return index >= leftCount && index < leftCount + rightCount;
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
