package com.sqlrec.connectors.milvus.filter;

import com.google.common.collect.Range;
import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.FilterUtils;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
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
import java.util.Map;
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

    /** A null result means no candidate can match the bound filter. */
    public static String buildJoinFilter(BoundFilter filter, List<String> rightFields) {
        validateFilter(filter.getCondition(), rightFields.size());
        rightFields.forEach(MilvusFilterBuilder::identifier);
        return renderJoinFilter(filter.getCondition(), filter, rightFields, false);
    }

    // Push NOT down before dropping UNKNOWN branches. NOT (NULL AND x) can still match when x is false.
    private static String renderJoinFilter(RexNode node, BoundFilter filter, List<String> fields, boolean negated) {
        if (node instanceof RexInputRef) {
            return joinOperand(node, filter, fields) + (negated ? " == false" : " == true");
        }
        RexCall call = (RexCall) node;
        List<RexNode> args = call.getOperands();
        RexNode first = args.get(0);
        if (call.isA(SqlKind.NOT)) return renderJoinFilter(first, filter, fields, !negated);
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            boolean and = call.isA(SqlKind.AND) != negated;
            List<String> expressions = new ArrayList<>();
            for (RexNode operand : args) {
                String expression = renderJoinFilter(operand, filter, fields, negated);
                if (expression == null) {
                    if (and) return null;
                } else {
                    expressions.add(expression);
                }
            }
            if (expressions.isEmpty()) return null;
            if (expressions.size() == 1) return expressions.get(0);
            return parenthesize(String.join(and ? " and " : " or ", expressions));
        }
        if (call.isA(SqlKind.IS_NULL) || call.isA(SqlKind.IS_NOT_NULL)) {
            return joinOperand(first, filter, fields)
                    + (call.isA(SqlKind.IS_NULL) != negated ? " IS NULL" : " IS NOT NULL");
        }
        if (isArrayOperator(call.getOperator().getName())) {
            if (!(first instanceof RexInputRef)) return renderMembership(call, filter, fields, negated);
            return renderJoinArray(call, filter, fields, negated);
        }
        RexNode second = args.get(1);
        String left = joinOperand(first, filter, fields);
        String right = joinOperand(second, filter, fields);
        if (left == null || right == null) return null;
        if (call.isA(SqlKind.LIKE)) {
            boolean notLike = "NOT LIKE".equalsIgnoreCase(call.getOperator().getName());
            return negateIfNeeded(left, left + " like " + right, negated != notLike);
        }
        SqlKind op = negated ? call.getKind().negateNullSafe() : call.getKind();
        if (first instanceof RexDynamicParam || second instanceof RexCall) {
            return right + " " + operator(op.reverse().sql) + " " + left;
        }
        return left + " " + operator(op.sql) + " " + right;
    }

    private static String negateIfNeeded(String field, String predicate, boolean negated) {
        if (!negated) return predicate;
        return parenthesize(field + " IS NOT NULL and not " + parenthesize(predicate));
    }

    private static String parenthesize(String expression) {
        return "(" + expression + ")";
    }

    private static String renderArray(RexCall array, Function<RexNode, String> renderElement) {
        return array.getOperands().stream().map(renderElement).collect(Collectors.joining(", ", "[", "]"));
    }

    private static String renderJoinArray(
            RexCall call, BoundFilter filter, List<String> rightFields, boolean negated) {
        String field = joinOperand(call.getOperands().get(0), filter, rightFields);
        RexNode valueNode = call.getOperands().get(1);
        String operatorName = call.getOperator().getName();
        Object value = filter.value(valueNode);
        if (value == null) return null;
        if (requiresArrayArgument(operatorName)) {
            if (!(value instanceof List)) {
                throw new IllegalArgumentException(operatorName + " expects an array in the Milvus vector filter");
            }
            if (((List<?>) value).isEmpty()) {
                boolean all = "array_contains_all".equalsIgnoreCase(operatorName);
                return all != negated ? field + " IS NOT NULL" : null;
            }
        }
        String predicate = operatorName.toUpperCase(Locale.ROOT) + "(" + field + ", " + formatValue(value) + ")";
        return negateIfNeeded(field, predicate, negated);
    }

    private static String renderMembership(
            RexCall contains, BoundFilter filter, List<String> rightFields, boolean negated) {
        RexNode array = contains.getOperands().get(0);
        Object input = filter.value(array);
        if (input == null) return null;
        if (!(input instanceof List)) throw new IllegalArgumentException("array_contains expects an array");
        String field = joinOperand(contains.getOperands().get(1), filter, rightFields);
        // SQLRec ignores NULL array elements. A NULL field value still yields UNKNOWN,
        // even for an empty array, so both forms must filter out NULL field values.
        String values = ((List<?>) input).stream().filter(Objects::nonNull).distinct()
                .map(MilvusFilterBuilder::formatValue).collect(Collectors.joining(", "));
        if (values.isEmpty()) return negated ? field + " IS NOT NULL" : null;
        return field + (negated ? " NOT IN [" : " IN [") + values + "]";
    }

    private static String joinOperand(RexNode node, BoundFilter filter, List<String> rightFields) {
        if (node instanceof RexInputRef) return rightField(rightFields, ((RexInputRef) node).getIndex());
        if (node instanceof RexCall) {
            RexCall call = (RexCall) node;
            List<RexNode> args = call.getOperands();
            String left = joinOperand(args.get(0), filter, rightFields);
            if (isCardinality(call)) return "ARRAY_LENGTH(" + left + ")";
            String right = joinOperand(args.get(1), filter, rightFields);
            if (left == null || right == null) return null;
            return parenthesize(left + " " + ARITHMETIC.get(call.getKind()) + " " + right);
        }
        Object value = filter.value(node);
        return value == null ? null : formatValue(value);
    }

    public static void validateFilter(RexNode condition, int fieldCount) {
        if (!supportsFilter(condition, fieldCount)) {
            throw new IllegalArgumentException("Unsupported vector lookup filter: " + condition);
        }
    }

    static boolean supportsFilter(RexNode node, int fieldCount) {
        if (isField(node, fieldCount) || node instanceof RexDynamicParam) {
            return node.getType().getSqlTypeName() == SqlTypeName.BOOLEAN;
        }
        if (!(node instanceof RexCall)) return false;
        RexCall call = (RexCall) node;
        List<RexNode> args = call.getOperands();
        if (args.isEmpty()) return false;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            return args.stream().allMatch(child -> supportsFilter(child, fieldCount));
        }
        RexNode first = args.get(0);
        if (call.isA(SqlKind.NOT)) {
            return args.size() == 1 && supportsFilter(first, fieldCount);
        }
        if (call.isA(SqlKind.IS_NULL) || call.isA(SqlKind.IS_NOT_NULL)) return isField(first, fieldCount);
        if (args.size() != 2) return false;
        RexNode second = args.get(1);
        boolean field = isField(first, fieldCount);
        if (call.isA(SqlKind.LIKE)) {
            String name = call.getOperator().getName();
            return field && isParameter(second) && ("LIKE".equalsIgnoreCase(name) || "NOT LIKE".equalsIgnoreCase(name));
        }
        if (isArrayOperator(call.getOperator().getName())) {
            if (!field) return supportsMembership(call, fieldCount);
            return requiresArrayArgument(call.getOperator().getName()) ? isArrayParameter(second) : isParameter(second);
        }
        if (!isComparison(call.getKind())) return false;
        return field && isField(second, fieldCount)
                || isParameter(second) && supportsOperand(first, fieldCount)
                || isParameter(first) && supportsOperand(second, fieldCount);
    }

    private static final Map<SqlKind, String> ARITHMETIC = Map.of(
            SqlKind.PLUS, "+", SqlKind.MINUS, "-", SqlKind.TIMES, "*", SqlKind.DIVIDE, "/", SqlKind.MOD, "%");

    private static boolean isCardinality(RexCall call) {
        return "CARDINALITY".equalsIgnoreCase(call.getOperator().getName());
    }

    // Milvus 2.6 accepts one arithmetic operation on a field and a constant, compared with a constant.
    private static boolean supportsOperand(RexNode node, int fieldCount) {
        if (!(node instanceof RexCall)) return isField(node, fieldCount);
        RexCall call = (RexCall) node;
        List<RexNode> args = call.getOperands();
        if (isCardinality(call)) {
            return args.size() == 1 && isField(args.get(0), fieldCount)
                    && args.get(0).getType().getSqlTypeName() == SqlTypeName.ARRAY;
        }
        if (!ARITHMETIC.containsKey(call.getKind()) || args.size() != 2
                || !SqlTypeName.NUMERIC_TYPES.contains(node.getType().getSqlTypeName())) return false;
        return isField(args.get(0), fieldCount) && isParameter(args.get(1))
                || (call.isA(SqlKind.PLUS) || call.isA(SqlKind.TIMES))
                && isParameter(args.get(0)) && isField(args.get(1), fieldCount);
    }

    private static boolean isField(RexNode node, int count) {
        if (!(node instanceof RexInputRef)) return false;
        int index = ((RexInputRef) node).getIndex();
        return index >= 0 && index < count;
    }

    private static boolean isParameter(RexNode node) {
        return node instanceof RexLiteral || node instanceof RexDynamicParam;
    }

    private static boolean isArrayParameter(RexNode node) {
        return node.getType().getSqlTypeName() == SqlTypeName.ARRAY && BoundFilter.isValue(node);
    }

    // array_contains(request.ids, item.id) translates to membership, unlike a document array field.
    private static boolean supportsMembership(RexCall contains, int fieldCount) {
        if (!"array_contains".equalsIgnoreCase(contains.getOperator().getName())
                || contains.getOperands().size() != 2) return false;
        RexNode array = contains.getOperands().get(0);
        RexNode field = contains.getOperands().get(1);
        if (!isArrayParameter(array) || !isField(field, fieldCount)) return false;
        SqlTypeName elementType = array.getType().getComponentType().getSqlTypeName();
        SqlTypeName fieldType = field.getType().getSqlTypeName();
        return (SqlTypeName.INT_TYPES.contains(elementType) && SqlTypeName.INT_TYPES.contains(fieldType))
                || (SqlTypeName.CHAR_TYPES.contains(elementType) && SqlTypeName.CHAR_TYPES.contains(fieldType));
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
}
