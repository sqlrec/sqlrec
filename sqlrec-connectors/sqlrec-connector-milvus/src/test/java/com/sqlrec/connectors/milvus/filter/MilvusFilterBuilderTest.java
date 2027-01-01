package com.sqlrec.connectors.milvus.filter;

import com.google.common.collect.Range;
import com.google.common.collect.TreeRangeSet;
import com.sqlrec.common.schema.BoundFilter;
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
import java.util.Map;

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
                JoinFilterFixture.render(condition, new Object[0], Arrays.asList("id", "category")));
    }

    @Test
    void rejectsPartialAndOrJoinFilters() {
        RexNode supported = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.INTEGER), integer(1));
        RexNode unsupported = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                        rexBuilder.makeCall(SqlStdOperatorTable.PLUS, input(1, SqlTypeName.INTEGER),
                                input(1, SqlTypeName.INTEGER)), integer(1)));

        for (RexNode condition : Arrays.asList(
                rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, unsupported),
                rexBuilder.makeCall(SqlStdOperatorTable.OR, supported, unsupported))) {
            assertThrows(IllegalArgumentException.class, () -> JoinFilterFixture.render(
                    condition, new Object[]{7}, Collections.singletonList("id")));
            assertFalse(JoinFilterFixture.supports(condition, 1, 1));
        }
    }

    @Test
    void buildsCorrelatedJoinFilterAndReversesOperator() {
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                input(0, SqlTypeName.INTEGER), input(1, SqlTypeName.INTEGER));

        assertTrue(JoinFilterFixture.supports(condition, 1, 1));
        assertEquals("id > 7", JoinFilterFixture.render(
                condition, new Object[]{7}, Collections.singletonList("id")));
    }

    @Test
    void supportsRightFieldComparedWithLiteral() {
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(1, SqlTypeName.VARCHAR), rexBuilder.makeLiteral("book"));

        assertTrue(JoinFilterFixture.supports(condition, 1, 1));
        assertEquals("category == \"book\"", JoinFilterFixture.render(
                condition, new Object[]{42}, Collections.singletonList("category")));
    }

    @Test
    void literalOnTheLeftOfJoinComparisonPreservesItsDirection() {
        var rightId = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                integer(7), input(1, SqlTypeName.INTEGER));
        assertTrue(JoinFilterFixture.supports(rightId, 1, 1));
        assertEquals("7 < id", JoinFilterFixture.render(rightId, new Object[]{42}, List.of("id")));

        for (int index : List.of(0, 2)) { // The left-only field and the first index beyond the right table.
            var invalid = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN,
                    integer(7), input(index, SqlTypeName.INTEGER));
            assertFalse(JoinFilterFixture.supports(invalid, 1, 1));
            assertThrows(IllegalArgumentException.class,
                    () -> JoinFilterFixture.render(invalid, new Object[]{42}, List.of("id")));
        }
    }

    @Test
    void resolvesNullComparisonOperandsToNoMatches() {
        RelDataType intType = types.createTypeWithNullability(types.createSqlType(SqlTypeName.INTEGER), true);
        RexNode left = rexBuilder.makeInputRef(intType, 0);
        RexNode right = rexBuilder.makeInputRef(intType, 1);
        RexNode sqlNull = rexBuilder.makeNullLiteral(intType);
        Object[] leftRow = {null};

        assertNull(JoinFilterFixture.render(
                rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, right, left), leftRow, List.of("id")));
        assertNull(JoinFilterFixture.render(
                rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, left, right), leftRow, List.of("id")));
        assertNull(JoinFilterFixture.render(
                rexBuilder.makeCall(SqlStdOperatorTable.NOT_EQUALS, right, sqlNull), leftRow, List.of("id")));
        assertNull(JoinFilterFixture.render(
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
                JoinFilterFixture.render(nested, new Object[]{null}, List.of("id")));
        assertNull(JoinFilterFixture.render(
                rexBuilder.makeCall(SqlStdOperatorTable.OR, noMatch, unknown),
                new Object[]{null}, List.of("id")));
    }

    @Test
    void acceptsSingleFieldArithmeticAndRejectsLeftOnlyPredicates() {
        RexNode leftOnly = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                input(0, SqlTypeName.INTEGER), integer(1));
        RexNode computed = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN,
                rexBuilder.makeCall(SqlStdOperatorTable.PLUS,
                        input(1, SqlTypeName.INTEGER), integer(1)), integer(2));

        assertFalse(JoinFilterFixture.supports(leftOnly, 1, 1));
        assertTrue(JoinFilterFixture.supports(computed, 1, 1));
        assertEquals("(id + 1) > 2", JoinFilterFixture.render(computed, new Object[]{7}, List.of("id")));
    }

    @Test
    void negatesCompoundPredicatesBeforeResolvingUnknownBranches() {
        RexNode left = input(0, SqlTypeName.INTEGER);
        RexNode right = input(1, SqlTypeName.INTEGER);
        RexNode price = rexBuilder.makeCall(SqlStdOperatorTable.MINUS, right, left);
        RexNode comparison = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, integer(10), price);
        RexNode other = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, right, integer(20));
        RexNode notAnd = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(SqlStdOperatorTable.AND, comparison, other));
        RexNode notOr = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(SqlStdOperatorTable.OR, comparison, other));
        assertEquals("((price - 5) <= 10 or price != 20)",
                JoinFilterFixture.render(notAnd, new Object[]{5}, List.of("price")));
        assertEquals("price != 20", JoinFilterFixture.render(notAnd, new Object[]{null}, List.of("price")));
        assertNull(JoinFilterFixture.render(notOr, new Object[]{null}, List.of("price")));
    }

    @Test
    void negatedLikePreservesNullAndEscapesPatterns() {
        RexNode like = rexBuilder.makeCall(SqlStdOperatorTable.LIKE,
                input(1, SqlTypeName.VARCHAR), input(0, SqlTypeName.VARCHAR));
        RexNode not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, like);
        assertEquals("(title IS NOT NULL and not (title like \"abc%\"))",
                JoinFilterFixture.render(not, new Object[]{"abc%"}, List.of("title")));
        assertNull(JoinFilterFixture.render(not, new Object[]{null}, List.of("title")));
    }

    @Test
    void rendersAllSupportedArithmeticWithBoundValuesAndReversedComparisons() {
        var price = input(0, SqlTypeName.INTEGER);
        var amount = rexBuilder.makeDynamicParam(price.getType(), 1);
        var limit = rexBuilder.makeDynamicParam(price.getType(), 0);
        var operators = Map.of(SqlStdOperatorTable.PLUS, "+", SqlStdOperatorTable.MINUS, "-",
                SqlStdOperatorTable.MULTIPLY, "*", SqlStdOperatorTable.DIVIDE, "/", SqlStdOperatorTable.MOD, "%");
        operators.forEach((operator, symbol) -> {
            var expression = rexBuilder.makeCall(operator, price, amount);
            var predicate = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, limit, expression);
            MilvusFilterBuilder.validateFilter(predicate, 1);
            assertEquals("(price " + symbol + " 5) <= 100", render(predicate, 100, 5));
            assertNull(render(predicate, null, 5));
            assertNull(render(predicate, 100, null));
        });
    }

    @Test
    void rejectsInvalidArithmeticEvenInAnOtherwiseSupportedOrBranch() {
        var price = input(0, SqlTypeName.INTEGER);
        var discount = input(1, SqlTypeName.INTEGER);
        var supported = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, price, integer(100));
        var discounted = rexBuilder.makeCall(SqlStdOperatorTable.MINUS, price, integer(10));
        for (var expr : List.of(rexBuilder.makeCall(SqlStdOperatorTable.MINUS, price, discount),
                rexBuilder.makeCall(SqlStdOperatorTable.MULTIPLY, discounted, integer(2)),
                rexBuilder.makeCall(SqlStdOperatorTable.MINUS, integer(5), price))) {
            var invalid = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, expr, integer(50));
            var predicate = rexBuilder.makeCall(SqlStdOperatorTable.OR, supported, invalid);
            assertThrows(IllegalArgumentException.class, () -> MilvusFilterBuilder.validateFilter(predicate, 2));
        }
    }

    @Test
    void negatesArrayLengthNullChecksAndBooleanColumnsAsOnePredicate() {
        var tags = rexBuilder.makeInputRef(types.createArrayType(types.createSqlType(SqlTypeName.VARCHAR), -1), 1);
        var active = input(2, SqlTypeName.BOOLEAN);
        var length = rexBuilder.makeCall(SqlStdOperatorTable.CARDINALITY, tags);
        var limit = rexBuilder.makeDynamicParam(length.getType(), 0);
        var longer = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, length, limit);
        var missing = rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, tags);
        var predicate = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(SqlStdOperatorTable.OR, longer, missing, active));
        assertEquals("(ARRAY_LENGTH(tags) <= 2 and tags IS NOT NULL and active == false)", render(predicate, 2));
        assertNull(render(predicate, (Object) null));
        assertEquals("(ARRAY_LENGTH(tags) > 2 or tags IS NULL or active == true)",
                render(rexBuilder.makeCall(SqlStdOperatorTable.NOT, predicate), 2));
    }

    private String render(RexNode condition, Object... params) {
        return MilvusFilterBuilder.buildJoinFilter(new BoundFilter(condition, params), List.of("price", "tags", "active"));
    }

    private RexInputRef input(int index, SqlTypeName type) {
        return rexBuilder.makeInputRef(types.createSqlType(type), index);
    }

    private RexNode integer(int value) {
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf(value));
    }
}
