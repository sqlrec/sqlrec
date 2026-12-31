package com.sqlrec.common.utils;

import com.google.common.collect.Range;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FilterUtilsTest {
    private RexBuilder rexBuilder;
    private RelDataTypeFactory types;

    @BeforeEach
    void setUp() {
        types = new JavaTypeFactoryImpl();
        rexBuilder = new RexBuilder(types);
    }

    @Test
    void recognizesOnlyEmptyArrayChecksOnRequestFields() {
        var array = rexBuilder.makeInputRef(types.createArrayType(types.createSqlType(SqlTypeName.BIGINT), -1), 0);
        var size = rexBuilder.makeCall(SqlStdOperatorTable.CARDINALITY, array);
        for (RexNode check : List.of(
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, size, integer(0)),
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, integer(0), size))) {
            var predicate = FilterUtils.requestPredicate(check, 1);
            assertTrue(predicate.apply(new Object[]{List.of()}));
            assertFalse(predicate.apply(new Object[]{List.of(101L, 102L)}));
            assertNull(predicate.apply(new Object[]{null}));
            assertNull(FilterUtils.requestPredicate(check, 0));
        }
        assertNull(FilterUtils.requestPredicate(rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, size, integer(1)), 1));
    }

    @Test
    void rejectsComputedFieldsAndUnsupportedRequestChecks() {
        var id = input(0, SqlTypeName.INTEGER);
        var document = input(1, SqlTypeName.BOOLEAN);
        var computed = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, id, integer(1));
        var map = rexBuilder.makeInputRef(types.createMapType(id.getType(), id.getType()), 0);
        var size = rexBuilder.makeCall(SqlStdOperatorTable.CARDINALITY, map);
        for (RexNode check : List.of(id, integer(0),
                rexBuilder.makeCall(SqlStdOperatorTable.NOT, document),
                rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, document),
                rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, computed),
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, id, integer(0)),
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, computed, integer(0)),
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, size, integer(0)))) {
            assertNull(FilterUtils.requestPredicate(check, 1), check::toString);
        }
    }

    @Test
    void requestFlagsPreserveUnknownUnderNegation() {
        var flag = input(1, SqlTypeName.BOOLEAN);
        var enabled = FilterUtils.requestPredicate(flag, 2);
        var disabled = FilterUtils.requestPredicate(rexBuilder.makeCall(SqlStdOperatorTable.NOT, flag), 2);
        var missing = FilterUtils.requestPredicate(rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, flag), 2);
        var present = FilterUtils.requestPredicate(rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, flag), 2);
        for (Boolean value : new Boolean[]{true, false, null}) {
            Object[] row = {false, value};
            assertEquals(value, enabled.apply(row));
            assertEquals(value == null ? null : !value, disabled.apply(row));
            assertEquals(value == null, missing.apply(row));
            assertEquals(value != null, present.apply(row));
        }
        assertNull(FilterUtils.requestPredicate(flag, 1));
    }

    @Test
    void likeRegexRespectsEscapesMetacharactersAndWildcards() {
        String regex = FilterUtils.likeToRegex("a!%!_[.]_%", '!', false);
        Pattern pattern = Pattern.compile(regex, Pattern.DOTALL);

        assertTrue(pattern.matcher("a%_[.]\nrest").matches());
        assertFalse(pattern.matcher("a%_(.)xrest").matches());
        assertTrue(Pattern.matches(FilterUtils.likeToRegex("a\\%", null, false), "a\\rest"));
    }

    @Test
    void likeRegexKeepsTheCallersTrailingEscapeRule() {
        assertNull(FilterUtils.likeToRegex("a\\", '\\', false));
        String regex = FilterUtils.likeToRegex("a\\", '\\', true);
        assertTrue(Pattern.matches(regex, "a\\"));
        assertFalse(Pattern.matches(regex, "a"));
    }

    @Test
    void pointRangeRequiresEqualClosedBounds() {
        assertTrue(FilterUtils.isPointRange(Range.singleton(7)));
        assertFalse(FilterUtils.isPointRange(Range.closed(7, 8)));
        assertFalse(FilterUtils.isPointRange(Range.closedOpen(7, 7)));
        assertFalse(FilterUtils.isPointRange(Range.atLeast(7)));
    }

    @Test
    void extractsPrimaryKeyWithEitherOperandOrder() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, integer(7), input(0, SqlTypeName.INTEGER));

        assertEquals(7L, FilterUtils.extractPrimaryKeyValue(
                Collections.singletonList(condition), 0));
        assertEquals(Collections.singletonList(condition), FilterUtils.getPrimaryKeyFilters(
                Collections.singletonList(condition), 0));
    }

    @Test
    void extractsKeyThroughWideningVarcharCastsInEitherOrder() {
        RexNode key = rexBuilder.makeInputRef(types.createSqlType(SqlTypeName.VARCHAR, 32), 0);
        RexNode literal = rexBuilder.makeLiteral("global");
        for (var target : List.of(types.createSqlType(SqlTypeName.VARCHAR, 64),
                types.createSqlType(SqlTypeName.VARCHAR))) {
            RexNode cast = rexBuilder.makeCast(target, key);
            for (RexNode condition : List.of(
                    rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, cast, literal),
                    rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, literal, cast))) {
                var filters = FilterUtils.getPrimaryKeyFilters(List.of(condition), 0);
                assertEquals("global", FilterUtils.extractPrimaryKeyValue(filters, 0));
                assertNull(FilterUtils.extractPrimaryKeyValue(filters, 1));
            }
        }
    }

    @Test
    void connectorPredicatesKeepTruncationInsideWideningCasts() {
        var bounded = types.createSqlType(SqlTypeName.VARCHAR, 12);
        var unbounded = types.createSqlType(SqlTypeName.VARCHAR);
        RexNode field = rexBuilder.makeInputRef(bounded, 0);
        RexNode truncated = rexBuilder.makeCast(bounded, input(1, SqlTypeName.VARCHAR));
        RexNode literal = rexBuilder.makeLiteral("global");
        var equals = SqlStdOperatorTable.EQUALS;
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.OR,
                rexBuilder.makeCall(equals, rexBuilder.makeCast(unbounded, field), literal),
                rexBuilder.makeCall(equals, rexBuilder.makeCast(unbounded, truncated), literal));
        RexNode expected = rexBuilder.makeCall(SqlStdOperatorTable.OR,
                rexBuilder.makeCall(equals, field, literal), rexBuilder.makeCall(equals, truncated, literal));
        assertEquals(expected, FilterUtils.stripWideningVarcharCasts(filter));
    }

    @Test
    void rejectsCastsThatCanChangeKeyValues() {
        RexNode key = input(0, SqlTypeName.VARCHAR);
        for (var target : List.of(types.createSqlType(SqlTypeName.VARCHAR, 3),
                types.createSqlType(SqlTypeName.CHAR, 10), types.createSqlType(SqlTypeName.INTEGER))) {
            RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                    rexBuilder.makeCast(target, key), rexBuilder.makeLiteral("123"));
            assertNull(FilterUtils.extractPrimaryKeyValue(List.of(condition), 0));
        }
    }

    @Test
    void skipsNonLiteralKeyEqualityWhenLookingForALookupValue() {
        RexNode key = input(0, SqlTypeName.INTEGER);
        RexNode otherColumn = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, key, input(1, SqlTypeName.INTEGER));
        RexNode literal = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, key, integer(7));
        RexNode both = rexBuilder.makeCall(SqlStdOperatorTable.AND, otherColumn, literal);

        assertEquals(Collections.singletonList(literal),
                FilterUtils.getPrimaryKeyFilters(Collections.singletonList(both), 0));
    }

    @Test
    void rejectsNonPrimaryKeyPredicates() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                input(0, SqlTypeName.INTEGER), integer(7));

        assertNull(FilterUtils.extractPrimaryKeyValue(Collections.singletonList(condition), 0));
        assertTrue(FilterUtils.getPrimaryKeyFilters(
                Collections.singletonList(condition), 0).isEmpty());
    }

    private RexInputRef input(int index, SqlTypeName type) {
        return rexBuilder.makeInputRef(types.createSqlType(type), index);
    }

    private RexNode integer(int value) {
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf(value));
    }
}
