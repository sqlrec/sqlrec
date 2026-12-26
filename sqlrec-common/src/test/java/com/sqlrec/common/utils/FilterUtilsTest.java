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
