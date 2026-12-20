package com.sqlrec.connectors.mongodb.handler;

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.mongodb.client.model.Filters;
import com.sqlrec.common.internal.utils.CalciteValueUtils;
import com.sqlrec.common.internal.utils.FilterUtils;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlLikeOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.calcite.avatica.util.DateTimeUtils.MILLIS_PER_DAY;

/** Translates Calcite predicates into MongoDB filters without performing I/O. */
final class MongoFilterTranslator {
    private final MongoConfig mongoConfig;

    MongoFilterTranslator(MongoConfig mongoConfig) {
        this.mongoConfig = mongoConfig;
    }

    Bson buildQuery(List<RexNode> filters) {
        if (filters == null || filters.isEmpty()) {
            return new Document();
        }
        return filters.size() == 1
                ? buildBsonFilter(filters.get(0), false)
                : Filters.and(translate(filters, false));
    }

    private List<Bson> translate(List<RexNode> conditions, boolean negated) {
        return conditions.stream().map(node -> buildBsonFilter(node, negated)).collect(Collectors.toList());
    }

    private static UnsupportedOperationException unsupported(RexNode node) {
        return new UnsupportedOperationException("Unsupported MongoDB filter: " + node);
    }

    // Push NOT down to each predicate. Negating a MongoDB filter would also match SQL UNKNOWN.
    private Bson buildBsonFilter(RexNode filter, boolean negated) {
        if (filter instanceof RexInputRef && filter.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            return Filters.eq(getFieldName(filter), !negated);
        }
        if (filter instanceof RexLiteral && filter.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            Boolean value = ((RexLiteral) filter).getValueAs(Boolean.class);
            return value != null && value != negated ? new Document() : Filters.expr(false);
        }
        if (!(filter instanceof RexCall)) {
            throw unsupported(filter);
        }
        RexCall call = (RexCall) filter;
        switch (call.getKind()) {
            case AND:
            case OR:
                List<Bson> terms = translate(call.getOperands(), negated);
                return call.isA(SqlKind.AND) != negated ? Filters.and(terms) : Filters.or(terms);
            case NOT:
                return buildBsonFilter(call.getOperands().get(0), !negated);
            case LIKE:
                return buildLikeFilter(call, negated);
            case SEARCH:
                return buildSearchFilter(call, negated);
            case IS_NULL:
            case IS_UNKNOWN:
            case IS_NOT_NULL:
                String name = getFieldName(call.getOperands().get(0));
                return call.isA(SqlKind.IS_NOT_NULL) != negated ? Filters.ne(name, null) : Filters.eq(name, null);
            case IS_TRUE:
            case IS_FALSE:
            case IS_NOT_TRUE:
            case IS_NOT_FALSE:
                return buildBooleanFilter(call, negated ? call.getKind().negate() : call.getKind());
            case EQUALS:
            case NOT_EQUALS:
            case GREATER_THAN:
            case GREATER_THAN_OR_EQUAL:
            case LESS_THAN:
            case LESS_THAN_OR_EQUAL:
            case IS_DISTINCT_FROM:
            case IS_NOT_DISTINCT_FROM:
                return buildComparisonFilter(call, negated ? call.getKind().negateNullSafe() : call.getKind());
            default:
                throw unsupported(call);
        }
    }

    private Bson buildLikeFilter(RexCall call, boolean negated) {
        String fieldName = getFieldName(call.getOperands().get(0));
        RexLiteral patternLiteral = getLiteral(call.getOperands().get(1));
        String pattern = patternLiteral.getValueAs(String.class);
        if (pattern == null) {
            return Filters.expr(false);
        }
        Character escape = null;
        if (call.getOperands().size() == 3) {
            RexLiteral escapeLiteral = getLiteral(call.getOperands().get(2));
            String escapeString = escapeLiteral.getValueAs(String.class);
            if (escapeString == null || escapeString.length() != 1) {
                throw unsupported(call);
            }
            escape = escapeString.charAt(0);
        }

        String regex = FilterUtils.likeToRegex(pattern, escape, false);
        if (regex == null) {
            throw unsupported(call);
        }
        SqlLikeOperator operator = (SqlLikeOperator) call.getOperator();
        // SQL wildcards also match line terminators. MongoDB's regex dot does not unless
        // dotAll is enabled, which would otherwise make LIKE pushdown lose valid rows.
        String regexOptions = operator.isCaseSensitive() ? "s" : "is";
        Bson likeFilter = Filters.regex(fieldName, regex, regexOptions);
        return operator.isNegated() != negated
                ? Filters.and(Filters.ne(fieldName, null), Filters.nor(likeFilter))
                : likeFilter;
    }

    private Bson buildBooleanFilter(RexCall call, SqlKind kind) {
        String name = getFieldName(call.getOperands().get(0));
        if (kind == SqlKind.IS_TRUE || kind == SqlKind.IS_FALSE) {
            return Filters.eq(name, kind == SqlKind.IS_TRUE);
        }
        return Filters.ne(name, kind == SqlKind.IS_NOT_TRUE);
    }

    private Bson buildSearchFilter(RexCall call, boolean negated) {
        if (call.getOperands().size() != 2) {
            throw unsupported(call);
        }
        RexNode fieldNode = call.getOperands().get(0);
        String fieldName = getFieldName(fieldNode);
        RexLiteral sargLiteral = getLiteral(call.getOperands().get(1));
        Sarg<?> sarg = sargLiteral.getValueAs(Sarg.class);
        if (sarg == null) {
            throw unsupported(call);
        }
        if (negated) {
            sarg = sarg.negate();
        }
        boolean includeNull = sarg.nullAs == RexUnknownAs.TRUE;
        if (sarg.isAll()) {
            return includeNull ? new Document() : Filters.ne(fieldName, null);
        }
        if (sarg.isNone()) {
            return includeNull ? Filters.eq(fieldName, null) : Filters.expr(false);
        }
        // Expand temporal ranges with their NULL policy intact before translating each comparison.
        SqlTypeName type = fieldNode.getType().getSqlTypeName();
        if (CalciteValueUtils.isTemporal(type)) {
            RexNode expanded = RexUtil.sargRef(new RexBuilder(new JavaTypeFactoryImpl()), fieldNode,
                    sarg, sargLiteral.getType(), RexUnknownAs.UNKNOWN);
            return buildBsonFilter(expanded, false);
        }

        if (sarg.isComplementedPoints()) {
            Bson excluded = Filters.nin(fieldName, pointValues(sarg.rangeSet.complement().asRanges(), type));
            return includeNull ? excluded : Filters.and(Filters.ne(fieldName, null), excluded);
        }
        List<Bson> alternatives = new ArrayList<>();
        if (sarg.isPoints()) {
            alternatives.add(Filters.in(fieldName, pointValues(sarg.rangeSet.asRanges(), type)));
        } else {
            for (Range<?> range : sarg.rangeSet.asRanges()) {
                alternatives.add(buildRangeFilter(fieldName, type, range));
            }
        }
        if (includeNull) {
            alternatives.add(Filters.eq(fieldName, null));
        }
        return alternatives.size() == 1 ? alternatives.get(0) : Filters.or(alternatives);
    }

    private List<Object> pointValues(Set<? extends Range<?>> ranges, SqlTypeName type) {
        List<Object> values = new ArrayList<>(ranges.size());
        for (Range<?> range : ranges) {
            values.add(convertSargValue(range.lowerEndpoint(), type));
        }
        return values;
    }

    private Bson buildRangeFilter(String fieldName, SqlTypeName typeName, Range<?> range) {
        if (FilterUtils.isPointRange(range)) {
            return Filters.eq(fieldName, convertSargValue(range.lowerEndpoint(), typeName));
        }

        List<Bson> bounds = new ArrayList<>(2);
        if (range.hasLowerBound()) {
            Object value = convertSargValue(range.lowerEndpoint(), typeName);
            bounds.add(range.lowerBoundType() == BoundType.CLOSED
                    ? Filters.gte(fieldName, value)
                    : Filters.gt(fieldName, value));
        }
        if (range.hasUpperBound()) {
            Object value = convertSargValue(range.upperEndpoint(), typeName);
            bounds.add(range.upperBoundType() == BoundType.CLOSED
                    ? Filters.lte(fieldName, value)
                    : Filters.lt(fieldName, value));
        }
        return bounds.size() == 1 ? bounds.get(0) : Filters.and(bounds);
    }

    private Object convertSargValue(Object value, SqlTypeName typeName) {
        if (value instanceof NlsString) {
            return ((NlsString) value).getValue();
        }
        if (value instanceof BigDecimal) {
            BigDecimal decimal = (BigDecimal) value;
            switch (typeName) {
                case TINYINT:
                case SMALLINT:
                case INTEGER:
                    return decimal.intValueExact();
                case BIGINT:
                    return decimal.longValueExact();
                case FLOAT:
                case REAL:
                case DOUBLE:
                    return decimal.doubleValue();
                default:
                    return decimal;
            }
        }
        return value;
    }

    private Bson buildComparisonFilter(RexCall call, SqlKind kind) {
        RexNode left = call.getOperands().get(0);
        RexNode right = call.getOperands().get(1);
        if (left instanceof RexLiteral) {
            return compare(right, kind.reverse(), (RexLiteral) left);
        }
        if (right instanceof RexLiteral) {
            return compare(left, kind, (RexLiteral) right);
        }
        // Raw BSON dates would compare the time component of DATE and the day component of TIME.
        if (isDateOrTime(left) || isDateOrTime(right)) {
            throw unsupported(call);
        }
        String leftName = getFieldName(left);
        String rightName = getFieldName(right);
        String operator = comparisonOperator(kind);
        if (kind == SqlKind.IS_DISTINCT_FROM || kind == SqlKind.IS_NOT_DISTINCT_FROM) {
            // SQL treats a missing field and an explicit BSON null as the same value.
            return Filters.expr(new Document(operator, List.of(
                    new Document("$ifNull", Arrays.asList("$" + leftName, null)),
                    new Document("$ifNull", Arrays.asList("$" + rightName, null)))));
        }
        return Filters.and(Filters.ne(leftName, null), Filters.ne(rightName, null),
                Filters.expr(new Document(operator, List.of("$" + leftName, "$" + rightName))));
    }

    private static boolean isDateOrTime(RexNode node) {
        SqlTypeName type = node.getType().getSqlTypeName();
        return type == SqlTypeName.DATE || type == SqlTypeName.TIME;
    }

    private Bson compare(RexNode field, SqlKind kind, RexLiteral literal) {
        String name = getFieldName(field);
        SqlTypeName type = field.getType().getSqlTypeName();
        SqlTypeName literalType = literal.getType().getSqlTypeName();
        if (literal.isNull()) {
            if (kind == SqlKind.IS_DISTINCT_FROM) {
                return Filters.ne(name, null);
            }
            if (kind == SqlKind.IS_NOT_DISTINCT_FROM) {
                return Filters.eq(name, null);
            }
            return Filters.expr(false);
        }
        if (type != literalType
                && (CalciteValueUtils.isTemporal(type) || CalciteValueUtils.isTemporal(literalType))) {
            throw unsupported(literal);
        }
        Bson comparison = compareValue(name, type, kind, literal);
        // $ne and $nor include missing/null fields, and $expr orders null before numbers.
        if (kind == SqlKind.NOT_EQUALS || (type == SqlTypeName.TIME && kind != SqlKind.IS_DISTINCT_FROM)) {
            return Filters.and(Filters.ne(name, null), comparison);
        }
        return comparison;
    }

    private Bson compareValue(String name, SqlTypeName type, SqlKind kind, RexLiteral literal) {
        String operator = comparisonOperator(kind);
        if (type == SqlTypeName.TIME) {
            return Filters.expr(new Document(operator, List.of(timeOfDay(name), literal.getValue2())));
        }
        // getValue2() returns an unscaled integer for DECIMAL.
        Object value = literal.getType().getSqlTypeName() == SqlTypeName.DECIMAL
                ? literal.getValueAs(BigDecimal.class) : MongoHandler.toBson(literal.getValue2(), type);
        if (type == SqlTypeName.DATE) {
            return compareDate(name, kind, (Date) value);
        }
        return "$eq".equals(operator) ? Filters.eq(name, value)
                : new Document(name, new Document(operator, value));
    }

    // Match the full UTC day, including documents written with a non-midnight time.
    private Bson compareDate(String name, SqlKind kind, Date start) {
        Date end = new Date(start.getTime() + MILLIS_PER_DAY);
        switch (kind) {
            case EQUALS:
            case IS_NOT_DISTINCT_FROM:
                return Filters.and(Filters.gte(name, start), Filters.lt(name, end));
            case NOT_EQUALS:
            case IS_DISTINCT_FROM:
                return Filters.nor(Filters.and(Filters.gte(name, start), Filters.lt(name, end)));
            case LESS_THAN:
                return Filters.lt(name, start);
            case LESS_THAN_OR_EQUAL:
                return Filters.lt(name, end);
            case GREATER_THAN:
                return Filters.gte(name, end);
            case GREATER_THAN_OR_EQUAL:
                return Filters.gte(name, start);
            default:
                throw new UnsupportedOperationException("Unsupported MongoDB date comparison: " + kind);
        }
    }

    // Match MongoHandler.fromBson's floorMod even for dates before 1970.
    private Document timeOfDay(String name) {
        Document millis = new Document("$toLong", "$" + name);
        Document remainder = new Document("$mod", List.of(millis, MILLIS_PER_DAY));
        Document positive = new Document("$add", List.of(remainder, MILLIS_PER_DAY));
        return new Document("$mod", List.of(positive, MILLIS_PER_DAY));
    }

    private String comparisonOperator(SqlKind kind) {
        switch (kind) {
            case EQUALS:
            case IS_NOT_DISTINCT_FROM:
                return "$eq";
            case NOT_EQUALS:
            case IS_DISTINCT_FROM:
                return "$ne";
            case GREATER_THAN:
                return "$gt";
            case GREATER_THAN_OR_EQUAL:
                return "$gte";
            case LESS_THAN:
                return "$lt";
            case LESS_THAN_OR_EQUAL:
                return "$lte";
            default:
                throw new UnsupportedOperationException("Unsupported MongoDB comparison: " + kind);
        }
    }

    private String getFieldName(RexNode node) {
        if (!(node instanceof RexInputRef)) {
            throw unsupported(node);
        }
        return mongoConfig.fieldSchemas.get(((RexInputRef) node).getIndex()).getName();
    }

    private RexLiteral getLiteral(RexNode node) {
        if (!(node instanceof RexLiteral)) {
            throw unsupported(node);
        }
        return (RexLiteral) node;
    }
}
