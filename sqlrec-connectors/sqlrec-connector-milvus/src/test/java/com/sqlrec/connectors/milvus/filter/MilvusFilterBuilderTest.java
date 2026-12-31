package com.sqlrec.connectors.milvus.filter;

import com.google.common.collect.Range;
import com.google.common.collect.TreeRangeSet;
import com.sqlrec.common.schema.FieldSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Sarg;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MilvusFilterBuilderTest {
    private RexBuilder rexBuilder;
    private RelDataTypeFactory types;
    private List<FieldSchema> fields;

    @BeforeEach
    void setUp() {
        types = new JavaTypeFactoryImpl();
        rexBuilder = new RexBuilder(types);
        fields = Arrays.asList(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema("category", "VARCHAR"));
    }

    @Test
    void buildsScanFilterAndEscapesStrings() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR),
                rexBuilder.makeLiteral("a\\\"b"));

        assertEquals("category == \"a\\\\\\\"b\"", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(condition), fields));
    }

    @Test
    void buildsMatchAllFilterFromPrimaryKey() {
        assertEquals("id IS NOT NULL", MilvusFilterBuilder.buildMatchAllFilter(fields, 0));
        assertThrows(IllegalArgumentException.class,
                () -> MilvusFilterBuilder.buildMatchAllFilter(fields, 2));
    }

    @Test
    void buildsLikeScanFilter() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.LIKE,
                input(1, SqlTypeName.VARCHAR),
                rexBuilder.makeLiteral("Movie%"));

        assertEquals("category like \"Movie%\"", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(condition), fields));
    }

    @Test
    void buildsNullFilters() {
        RexNode category = input(1, SqlTypeName.VARCHAR);

        assertEquals("category IS NULL", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(
                        rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, category)), fields));
        assertEquals("category IS NOT NULL", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(
                        rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, category)), fields));
    }

    @Test
    void usesMilvusNotEqualsOperator() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.NOT_EQUALS,
                input(0, SqlTypeName.INTEGER),
                integer(1));

        assertEquals("id != 1", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(condition), fields));
    }

    @Test
    void buildsNotInFromComplementedSearchArgument() {
        TreeRangeSet<BigDecimal> excluded = TreeRangeSet.create();
        excluded.add(Range.singleton(BigDecimal.ONE));
        excluded.add(Range.singleton(BigDecimal.valueOf(2)));
        Sarg<BigDecimal> sarg = Sarg.of(RexUnknownAs.UNKNOWN, excluded.complement());
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.SEARCH,
                input(0, SqlTypeName.INTEGER),
                rexBuilder.makeSearchArgumentLiteral(
                        sarg, types.createSqlType(SqlTypeName.INTEGER)));

        assertEquals("id NOT IN [1, 2]", MilvusFilterBuilder.buildScanFilter(
                Collections.singletonList(condition), fields));
    }

    @Test
    void expandsSearchRangesWithoutLosingBoundsOrExcludedValues() {
        var id = input(0, SqlTypeName.BIGINT);
        var ranges = TreeRangeSet.<BigDecimal>create();
        ranges.add(Range.closed(new BigDecimal("9000000000"), new BigDecimal("9000000004")));
        var between = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, id,
                rexBuilder.makeSearchArgumentLiteral(Sarg.of(RexUnknownAs.UNKNOWN, ranges), id.getType()));
        assertEquals("(id >= 9000000000) AND (id <= 9000000004)",
                MilvusFilterBuilder.buildScanFilter(List.of(between), fields));

        ranges.remove(Range.singleton(new BigDecimal("9000000002")));
        var withHole = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, id,
                rexBuilder.makeSearchArgumentLiteral(Sarg.of(RexUnknownAs.UNKNOWN, ranges), id.getType()));
        assertEquals("((id >= 9000000000) AND (id < 9000000002)) OR ((id > 9000000002) AND (id <= 9000000004))",
                MilvusFilterBuilder.buildScanFilter(List.of(withHole), fields));
    }

    @Test
    void translatesBooleanReferencesAndSingleFieldAddition() {
        var columns = List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("active", "BOOLEAN"));
        var id = input(0, SqlTypeName.INTEGER);
        var active = input(1, SqlTypeName.BOOLEAN);
        var incremented = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, id, integer(1));
        var comparison = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, incremented, integer(2));
        var filter = rexBuilder.makeCall(SqlStdOperatorTable.AND, active, comparison);
        assertEquals("(active == true) AND (id + 1 > 2)", MilvusFilterBuilder.buildScanFilter(List.of(filter), columns));

        var twoFields = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, id, id);
        var unsupported = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, twoFields, integer(2));
        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(List.of(unsupported), columns));
    }

    @Test
    void escapesControlCharactersInStrings() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR),
                rexBuilder.makeLiteral("line1\nline2\t"));

        assertEquals("category == \"line1\\nline2\\t\"",
                MilvusFilterBuilder.buildScanFilter(
                        Collections.singletonList(condition), fields));
    }

    @Test
    void rejectsUnsupportedLikeVariants() {
        RexNode category = input(1, SqlTypeName.VARCHAR);
        RexNode pattern = rexBuilder.makeLiteral("Movie\\_%");
        RexNode escaped = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, category, pattern, rexBuilder.makeLiteral("\\"));
        RexNode negated = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(SqlStdOperatorTable.LIKE, category, rexBuilder.makeLiteral("Movie%")));
        for (RexNode filter : List.of(escaped, negated)) {
            assertThrows(UnsupportedOperationException.class,
                    () -> MilvusFilterBuilder.buildScanFilter(List.of(filter), fields));
        }
    }

    @Test
    void refusesPartialCompoundScanFilter() {
        RexNode supported = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(0, SqlTypeName.INTEGER), integer(1));
        RexNode unsupported = rexBuilder.makeCall(SqlStdOperatorTable.NOT, supported);

        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(List.of(supported, unsupported), fields));
    }

    @Test
    void validatesMilvusFieldNames() {
        List<FieldSchema> unsafe = Collections.singletonList(
                new FieldSchema("id or true", "INTEGER"));
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(0, SqlTypeName.INTEGER), integer(1));

        assertThrows(IllegalArgumentException.class, () ->
                MilvusFilterBuilder.buildScanFilter(Collections.singletonList(condition), unsafe));
    }

    @Test
    void preservesNestedScanAndJoinFormatting() {
        RexNode id = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(0, SqlTypeName.INTEGER), integer(1));
        RexNode categoryA = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR), rexBuilder.makeLiteral("a"));
        RexNode categoryB = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR), rexBuilder.makeLiteral("b"));
        RexNode eitherCategory = rexBuilder.makeCall(SqlStdOperatorTable.OR, categoryA, categoryB);
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.AND, id, eitherCategory);

        String expected = "(id == 1) AND ((category == \"a\") OR (category == \"b\"))";
        assertEquals(expected, MilvusFilterBuilder.buildScanFilter(List.of(condition), fields));
        assertEquals(expected, MilvusFilterBuilder.buildScanFilter(List.of(id, eitherCategory), fields));
        assertEquals("(id == 1 and (category == \"a\" or category == \"b\"))",
                MilvusFilterBuilder.buildJoinFilter(condition, new Object[0], Arrays.asList("id", "category")));
    }

    @Test
    void simplifiesRequestGuardsOnEitherSideOfAndOr() {
        var flag = rexBuilder.makeInputRef(types.createTypeWithNullability(types.createSqlType(SqlTypeName.BOOLEAN), true), 0);
        var remote = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, input(1, SqlTypeName.INTEGER), integer(10));
        for (var operands : List.of(List.of(flag, remote), List.of(remote, flag))) {
            var and = rexBuilder.makeCall(SqlStdOperatorTable.AND, operands);
            var or = rexBuilder.makeCall(SqlStdOperatorTable.OR, operands);
            for (Boolean value : new Boolean[]{true, false, null}) {
                var row = new Object[]{value};
                boolean matches = Boolean.TRUE.equals(value);
                assertEquals(matches ? "id > 10" : null, MilvusFilterBuilder.buildJoinFilter(and, row, List.of("id")));
                assertEquals(matches ? "" : "id > 10", MilvusFilterBuilder.buildJoinFilter(or, row, List.of("id")));
            }
        }
    }

    @Test
    void simplifiesConstantAndNestedRequestBranches() {
        var first = input(0, SqlTypeName.BOOLEAN);
        var second = input(1, SqlTypeName.BOOLEAN);
        var id = input(2, SqlTypeName.INTEGER);
        var a = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, id, integer(10));
        var b = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, id, integer(20));
        var names = List.of("id");
        Object[] bothTrue = {true, true};
        Object[] bothFalse = {false, false};
        assertEquals("", MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.AND, first, second), bothTrue, names));
        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.OR, first, second), bothFalse, names));

        var and = rexBuilder.makeCall(SqlStdOperatorTable.AND, rexBuilder.makeCall(SqlStdOperatorTable.OR, first, a), b);
        var or = rexBuilder.makeCall(SqlStdOperatorTable.OR, rexBuilder.makeCall(SqlStdOperatorTable.AND, first, a), b);
        assertEquals("id < 20", MilvusFilterBuilder.buildJoinFilter(and, bothTrue, names));
        assertEquals("id < 20", MilvusFilterBuilder.buildJoinFilter(or, bothFalse, names));
        assertEquals("(id > 10 and id < 20)", MilvusFilterBuilder.buildJoinFilter(and, bothFalse, names));
        assertEquals("(id > 10 or id < 20)", MilvusFilterBuilder.buildJoinFilter(or, bothTrue, names));
    }

    @Test
    void rejectsPartialAndOrJoinFilters() {
        RexNode supported = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.INTEGER), integer(1));
        RexNode unsupported = rexBuilder.makeCall(SqlStdOperatorTable.NOT, supported);

        for (RexNode condition : Arrays.asList(
                rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, unsupported),
                rexBuilder.makeCall(SqlStdOperatorTable.OR, supported, unsupported))) {
            assertThrows(IllegalArgumentException.class, () -> MilvusFilterBuilder.buildJoinFilter(
                    condition, new Object[]{7}, Collections.singletonList("id")));
            assertFalse(MilvusFilterBuilder.supportsJoinFilter(condition, 1, 1));
        }
    }

    @Test
    void buildsCorrelatedJoinFilterAndReversesOperator() {
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                input(0, SqlTypeName.INTEGER), input(1, SqlTypeName.INTEGER));

        assertTrue(MilvusFilterBuilder.supportsJoinFilter(condition, 1, 1));
        assertEquals("id > 7", MilvusFilterBuilder.buildJoinFilter(
                condition, new Object[]{7}, Collections.singletonList("id")));
    }

    @Test
    void supportsRightFieldComparedWithLiteral() {
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR), rexBuilder.makeLiteral("book"));

        assertTrue(MilvusFilterBuilder.supportsJoinFilter(condition, 1, 1));
        assertEquals("category == \"book\"", MilvusFilterBuilder.buildJoinFilter(
                condition, new Object[]{42}, Collections.singletonList("category")));
    }

    @Test
    void literalOnTheLeftOfJoinComparisonPreservesItsDirection() {
        var rightId = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                integer(7), input(1, SqlTypeName.INTEGER));
        assertTrue(MilvusFilterBuilder.supportsJoinFilter(rightId, 1, 1));
        assertEquals("7 < id", MilvusFilterBuilder.buildJoinFilter(rightId, new Object[]{42}, List.of("id")));

        for (int index : List.of(0, 2)) { // The left-only field and the first index beyond the right table.
            var invalid = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                    integer(7), input(index, SqlTypeName.INTEGER));
            assertFalse(MilvusFilterBuilder.supportsJoinFilter(invalid, 1, 1));
            assertThrows(IllegalArgumentException.class,
                    () -> MilvusFilterBuilder.buildJoinFilter(invalid, new Object[]{42}, List.of("id")));
        }
    }

    @Test
    void resolvesNullComparisonOperandsToNoMatches() {
        RelDataType intType = types.createTypeWithNullability(types.createSqlType(SqlTypeName.INTEGER), true);
        RexNode left = rexBuilder.makeInputRef(intType, 0);
        RexNode right = rexBuilder.makeInputRef(intType, 1);
        RexNode sqlNull = rexBuilder.makeNullLiteral(intType);
        Object[] leftRow = {null};

        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, right, left), leftRow, List.of("id")));
        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, left, right), leftRow, List.of("id")));
        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.NOT_EQUALS, right, sqlNull), leftRow, List.of("id")));
        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, sqlNull, right), leftRow, List.of("id")));
    }

    @Test
    void retainsOnlyBranchesThatCanMatchInsideNestedFilter() {
        RelDataType intType = types.createTypeWithNullability(types.createSqlType(SqlTypeName.INTEGER), true);
        RexNode left = rexBuilder.makeInputRef(intType, 0);
        RexNode id = rexBuilder.makeInputRef(intType, 1);
        RexNode unknown = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, id, left);
        RexNode idAbove10 = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, id, integer(10));
        RexNode idBelow20 = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, id, integer(20));
        RexNode noMatch = rexBuilder.makeCall(SqlStdOperatorTable.AND, idBelow20, unknown);
        RexNode nested = rexBuilder.makeCall(SqlStdOperatorTable.OR, noMatch,
                rexBuilder.makeCall(SqlStdOperatorTable.AND, idAbove10, idBelow20));

        assertEquals("(id > 10 and id < 20)",
                MilvusFilterBuilder.buildJoinFilter(nested, new Object[]{null}, List.of("id")));
        assertNull(MilvusFilterBuilder.buildJoinFilter(
                rexBuilder.makeCall(SqlStdOperatorTable.OR, noMatch, unknown),
                new Object[]{null}, List.of("id")));
    }

    @Test
    void rejectsLeftOnlyAndComputedJoinPredicates() {
        RexNode leftOnly = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(0, SqlTypeName.INTEGER), integer(1));
        RexNode computed = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN,
                rexBuilder.makeCall(SqlStdOperatorTable.PLUS,
                        input(1, SqlTypeName.INTEGER), integer(1)), integer(2));

        assertFalse(MilvusFilterBuilder.supportsJoinFilter(leftOnly, 1, 1));
        assertFalse(MilvusFilterBuilder.supportsJoinFilter(computed, 1, 1));
    }

    private RexInputRef input(int index, SqlTypeName type) {
        return rexBuilder.makeInputRef(types.createSqlType(type), index);
    }

    private RexNode integer(int value) {
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf(value));
    }
}
