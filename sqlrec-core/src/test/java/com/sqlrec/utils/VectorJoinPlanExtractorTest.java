package com.sqlrec.utils;

import com.sqlrec.common.schema.VectorSearchable;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class VectorJoinPlanExtractorTest {
    private RexBuilder rexBuilder;
    private RelDataType joinedRowType;

    @BeforeEach
    public void setUp() {
        JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();
        rexBuilder = new RexBuilder(typeFactory);
        joinedRowType = typeFactory.builder()
                .add("user_id", SqlTypeName.INTEGER)
                .add("preferred_category", SqlTypeName.VARCHAR)
                .add("item_id", SqlTypeName.INTEGER)
                .add("category", SqlTypeName.VARCHAR)
                .build();
    }

    @Test
    public void keepsLeftOnlyConditionOnLeftInput() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                input(0),
                integer(10));

        var split = extractFilter(condition).filters();

        assertEquals(condition, split.local());
        assertNull(split.remote());
    }

    @Test
    public void pushesRightOnlyConditionToMilvus() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                input(3),
                rexBuilder.makeLiteral("book"));

        var split = extractFilter(condition).filters();

        assertNull(split.local());
        assertEquals(condition, split.remote());
    }

    @Test
    void stripsWideningVarcharCastsWithoutComputingExtraColumns() {
        var types = rexBuilder.getTypeFactory();
        var bounded = types.createSqlType(SqlTypeName.VARCHAR, 32);
        var right = rexBuilder.makeInputRef(bounded, 3);
        var left = input(1);
        var equals = SqlStdOperatorTable.EQUALS;
        var widened = rexBuilder.makeCast(left.getType(), right);
        var pushed = extractFilter(rexBuilder.makeCall(equals, left, widened));
        assertEquals(rexBuilder.makeCall(equals, left, right), pushed.filters().remote());
        assertEquals(0, pushed.lookup().extraCount());
    }

    @Test
    public void pushesCorrelatedConditionToMilvus() {
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                input(1),
                input(3));

        var plan = extractFilter(condition);
        assertNull(plan.filters().local());
        assertEquals(condition, plan.filters().remote());
        var lookup = plan.lookup();
        assertEquals(0, lookup.extraCount());
        var parameter = rexBuilder.makeDynamicParam(input(1).getType(), 0);
        assertEquals(rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, parameter, input(1)), lookup.condition());
        assertEquals("movie", lookup.bind(new Object[]{10, "movie"}).value(parameter));
    }

    @Test
    public void splitsIndependentLeftAndRightConjunctions() {
        RexNode leftCondition = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN, input(0), integer(10));
        RexNode rightCondition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("book"));
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.AND, leftCondition, rightCondition);

        var split = extractFilter(condition).filters();

        assertEquals(leftCondition, split.local());
        assertEquals(rightCondition, split.remote());
    }

    @Test
    public void rejectsUnsupportedRightCondition() {
        assertThrows(IllegalArgumentException.class, () -> extractFilter(unsupportedComparison()));
    }

    private RexNode unsupportedComparison() {
        RexNode sum = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, input(2), input(2));
        return rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, sum, integer(10));
    }

    @Test
    public void rejectsWholeOrWhenOneBranchCannotBePushed() {
        RexNode supported = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("book"));
        RexNode unsupported = unsupportedComparison();
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.OR, supported, unsupported);

        assertThrows(IllegalArgumentException.class, () -> extractFilter(condition));
    }

    @Test
    public void pushesWholeOrWhenEveryBranchIsSupported() {
        RexNode first = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("book"));
        RexNode second = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("movie"));
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.OR, first, second);

        var split = extractFilter(condition).filters();

        assertNull(split.local());
        assertEquals(condition, split.remote());
    }

    @Test
    public void rejectsAllPushdownWhenOneAndTermIsUnsupported() {
        RexNode supported = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("book"));
        RexNode unsupported = unsupportedComparison();
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.AND, supported, unsupported);

        assertThrows(IllegalArgumentException.class, () -> extractFilter(condition));
    }

    @Test
    public void bindsOrThatMixesLeftAndRightConditions() {
        RexNode leftCondition = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN, input(0), integer(10));
        RexNode rightCondition = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, input(3), rexBuilder.makeLiteral("book"));

        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.OR, leftCondition, rightCondition);
        var plan = extractFilter(condition);
        assertNull(plan.filters().local());
        assertEquals(condition, plan.filters().remote());
        var lookup = plan.lookup();
        assertEquals(1, lookup.extraCount());
        var category = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, input(1), rexBuilder.makeLiteral("book"));
        var guard = rexBuilder.makeDynamicParam(leftCondition.getType(), 0);
        assertEquals(rexBuilder.makeCall(SqlStdOperatorTable.OR, guard, category), lookup.condition());
        assertNull(lookup.bind(new Object[]{11, "movie", true}).getCondition());
        assertEquals(category, lookup.bind(new Object[]{7, "movie", false}).getCondition());
    }

    @Test
    public void rejectsNonInnerAndNonTrueJoins() {
        LogicalJoin outerJoin = mock(LogicalJoin.class);
        when(outerJoin.getJoinType()).thenReturn(JoinRelType.LEFT);
        assertFalse(VectorJoinPlanExtractor.extract(
                mock(LogicalSort.class), mock(LogicalProject.class), null, outerJoin).isPresent());

        LogicalJoin conditionalJoin = mock(LogicalJoin.class);
        when(conditionalJoin.getJoinType()).thenReturn(JoinRelType.INNER);
        when(conditionalJoin.getCondition()).thenReturn(rexBuilder.makeLiteral(false));
        assertFalse(VectorJoinPlanExtractor.extract(
                mock(LogicalSort.class), mock(LogicalProject.class), null, conditionalJoin).isPresent());
    }

    @Test
    public void rejectsWrappedOrNonVectorRightInput() {
        LogicalJoin wrapped = mock(LogicalJoin.class);
        when(wrapped.getJoinType()).thenReturn(JoinRelType.INNER);
        when(wrapped.getCondition()).thenReturn(rexBuilder.makeLiteral(true));
        when(wrapped.getRight()).thenReturn(mock(LogicalFilter.class));
        assertFalse(VectorJoinPlanExtractor.extract(
                mock(LogicalSort.class), mock(LogicalProject.class), null, wrapped).isPresent());

        PlanFixture fixture = planFixture(false);
        assertFalse(fixture.extract().isPresent());
    }

    @Test
    public void skipsVectorLookupWithoutLimit() {
        PlanFixture fixture = planFixture(true);
        fixture.fetch = null;
        assertTrue(fixture.extract().isEmpty());
    }

    @Test
    public void acceptsOnlyZeroOffsetForVectorLookup() {
        PlanFixture fixture = planFixture(true);
        fixture.offset = integer(0);
        assertEquals(3, fixture.extract().orElseThrow().topK());

        fixture.offset = integer(1);
        assertThrows(IllegalArgumentException.class, fixture::extract);
        fixture.offset = rexBuilder.makeExactLiteral(BigDecimal.valueOf(1L << 32));
        assertThrows(IllegalArgumentException.class, fixture::extract);
        fixture.offset = rexBuilder.makeDynamicParam(rexBuilder.getTypeFactory().createSqlType(SqlTypeName.INTEGER), 0);
        assertThrows(IllegalArgumentException.class, fixture::extract);
    }

    @Test
    public void ignoresOrdinaryMultiColumnSortAndSameSideIp() {
        PlanFixture ordinary = planFixture(true);
        when(ordinary.project.getRowType()).thenReturn(rexBuilder.getTypeFactory().builder()
                .add("user_id", SqlTypeName.INTEGER).add("item_id", SqlTypeName.INTEGER).build());
        when(ordinary.project.getProjects()).thenReturn(Arrays.asList(input(0), input(2)));
        ordinary.collation = RelCollations.of(Arrays.asList(
                new RelFieldCollation(0), new RelFieldCollation(1)));
        assertFalse(ordinary.extract().isPresent());

        PlanFixture sameSide = planFixture(true);
        sameSide.setScoreCall(1, 0);
        sameSide.offset = integer(1);
        assertFalse(sameSide.extract().isPresent());
    }

    @Test
    public void acceptsReversedIpOperandsWithDescendingCollation() {
        PlanFixture fixture = planFixture(true);
        fixture.setScoreCall(3, 1);
        fixture.collation = RelCollations.of(
                new RelFieldCollation(0, RelFieldCollation.Direction.DESCENDING));

        Optional<VectorJoinPlanExtractor.VectorLookupPlan> extracted = fixture.extract();

        assertTrue(extracted.isPresent());
        assertEquals(1, extracted.get().leftEmbeddingIndex());
        assertEquals("embedding", extracted.get().rightEmbeddingField());
        assertEquals(3, extracted.get().topK());
        assertEquals(4, ((org.apache.calcite.rex.RexInputRef)
                extracted.get().rewriteProjects(4).get(0)).getIndex());
    }

    private VectorJoinPlanExtractor.VectorLookupPlan extractFilter(RexNode condition) {
        var fixture = planFixture(true);
        var filter = mock(LogicalFilter.class);
        when(filter.getCondition()).thenReturn(condition);
        var sort = LogicalSort.create(fixture.project, fixture.collation, null, fixture.fetch);
        return VectorJoinPlanExtractor.extract(sort, fixture.project, filter, fixture.join).orElseThrow();
    }

    private boolean supportsTestFilter(RexNode condition) {
        if (condition instanceof RexDynamicParam) return true;
        if (!(condition instanceof RexCall)) {
            return false;
        }
        RexCall call = (RexCall) condition;
        if (call.isA(SqlKind.AND) || call.isA(SqlKind.OR)) {
            return call.getOperands().stream().allMatch(this::supportsTestFilter);
        }
        return call.getOperands().size() == 2
                && call.getOperands().stream().allMatch(operand ->
                        operand instanceof RexInputRef || operand instanceof RexLiteral || operand instanceof RexDynamicParam)
                && call.getOperands().stream().anyMatch(RexInputRef.class::isInstance);
    }

    private RexNode input(int index) {
        return rexBuilder.makeInputRef(
                joinedRowType.getFieldList().get(index).getType(), index);
    }

    private RexNode integer(int value) {
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf(value));
    }

    private PlanFixture planFixture(boolean vectorRight) {
        return new PlanFixture(vectorRight);
    }

    private final class PlanFixture {
        private final LogicalProject project = mock(LogicalProject.class);
        private final LogicalJoin join = mock(LogicalJoin.class);
        private final LogicalTableScan rightScan = mock(LogicalTableScan.class);
        private final RelNode left = mock(RelNode.class);
        private final RelOptTable rightTable = mock(RelOptTable.class);
        private final RelDataType leftType;
        private final RelDataType rightType;
        private final RelDataType scoreType;
        private org.apache.calcite.rel.RelCollation collation =
                RelCollations.of(new RelFieldCollation(0));
        private RexNode offset;
        private RexNode fetch = integer(3);

        private PlanFixture(boolean vectorRight) {
            JavaTypeFactoryImpl typeFactory = (JavaTypeFactoryImpl) rexBuilder.getTypeFactory();
            RelOptCluster cluster = RelOptCluster.create(
                    new VolcanoPlanner(), rexBuilder);
            leftType = typeFactory.builder()
                    .add("user_id", SqlTypeName.INTEGER)
                    .add("embedding", SqlTypeName.ANY)
                    .build();
            rightType = typeFactory.builder()
                    .add("item_id", SqlTypeName.INTEGER)
                    .add("embedding", SqlTypeName.ANY)
                    .build();
            scoreType = typeFactory.createSqlType(SqlTypeName.DOUBLE);

            when(join.getJoinType()).thenReturn(JoinRelType.INNER);
            when(join.getCondition()).thenReturn(rexBuilder.makeLiteral(true));
            when(join.getLeft()).thenReturn(left);
            when(join.getRight()).thenReturn(rightScan);
            when(join.getCluster()).thenReturn(cluster);
            when(left.getRowType()).thenReturn(leftType);
            when(rightScan.getRowType()).thenReturn(rightType);
            when(rightScan.getTable()).thenReturn(rightTable);
            VectorSearchable vectorTable = mock(VectorSearchable.class);
            org.mockito.Mockito.doAnswer(call -> {
                if (!supportsTestFilter(call.getArgument(0))) throw new IllegalArgumentException("Unsupported filter");
                return null;
            }).when(vectorTable).validateFilter(org.mockito.ArgumentMatchers.any());
            when(rightTable.unwrap(VectorSearchable.class)).thenReturn(
                    vectorRight ? vectorTable : null);

            when(project.getCluster()).thenReturn(cluster);
            when(project.getTraitSet()).thenReturn(cluster.traitSet());
            when(project.getRowType()).thenReturn(typeFactory.builder()
                    .add("score", scoreType)
                    .build());
            setScoreCall(1, 3);
        }

        private void setScoreCall(int firstIndex, int secondIndex) {
            SqlOperator ip = new SqlFunction(
                    "ip",
                    SqlKind.OTHER_FUNCTION,
                    ReturnTypes.DOUBLE,
                    null,
                    OperandTypes.ANY_ANY,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION);
            RexCall score = (RexCall) rexBuilder.makeCall(
                    ip,
                    rexBuilder.makeInputRef(
                            firstIndex < 2
                                    ? leftType.getFieldList().get(firstIndex).getType()
                                    : rightType.getFieldList().get(firstIndex - 2).getType(),
                            firstIndex),
                    rexBuilder.makeInputRef(
                            secondIndex < 2
                                    ? leftType.getFieldList().get(secondIndex).getType()
                                    : rightType.getFieldList().get(secondIndex - 2).getType(),
                            secondIndex));
            when(project.getProjects()).thenReturn(Collections.singletonList(score));
        }

        private Optional<VectorJoinPlanExtractor.VectorLookupPlan> extract() {
            LogicalSort sort = LogicalSort.create(
                    project, collation, offset, fetch);
            return VectorJoinPlanExtractor.extract(sort, project, null, join);
        }
    }
}
