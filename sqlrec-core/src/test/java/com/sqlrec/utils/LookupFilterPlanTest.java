package com.sqlrec.utils;

import com.sqlrec.common.schema.BoundFilter;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.apache.calcite.sql.fun.SqlStdOperatorTable.*;
import static org.junit.jupiter.api.Assertions.*;

class LookupFilterPlanTest {
    private final JavaTypeFactoryImpl types = new JavaTypeFactoryImpl();
    private final RexBuilder builder = new RexBuilder(types);
    private final RexNode flag = builder.makeInputRef(
            types.createTypeWithNullability(types.createSqlType(SqlTypeName.BOOLEAN), true), 0);
    private final RexNode id = builder.makeInputRef(types.createSqlType(SqlTypeName.INTEGER), 1);
    private final RexNode remote = builder.makeCall(GREATER_THAN, id, builder.makeExactLiteral(BigDecimal.TEN));

    private LookupFilterPlan plan(RexNode condition) {
        return new LookupFilterPlan(condition, 1, List.of());
    }

    @Test
    void simplifiesBothOperandOrdersForTrueFalseAndUnknown() {
        for (var operands : List.of(List.of(flag, remote), List.of(remote, flag))) {
            var and = plan(builder.makeCall(AND, operands));
            var or = plan(builder.makeCall(OR, operands));
            for (Boolean value : new Boolean[]{true, false, null}) {
                var row = new Object[]{value};
                if (Boolean.TRUE.equals(value)) {
                    assertEquals(plan(remote).condition(), and.bind(row).getCondition());
                    assertSame(BoundFilter.ALL, or.bind(row));
                } else {
                    assertTrue(and.bind(row).matchesNothing());
                    assertEquals(plan(remote).condition(), or.bind(row).getCondition());
                }
            }
        }
    }

    @Test
    void simplifiesGuardsWithProjectsAndKeepsTheirParameters() {
        var threshold = builder.makeInputRef(id.getType(), 1);
        var document = builder.makeInputRef(id.getType(), 2);
        var comparison = builder.makeCall(GREATER_THAN, document, threshold);
        var project = builder.makeCall(PLUS, document, threshold);
        var or = new LookupFilterPlan(builder.makeCall(OR, flag, comparison), 2, List.of(project));
        var and = new LookupFilterPlan(builder.makeCall(AND, flag, comparison), 2, List.of(project));
        var parameter = ((RexCall) or.projects().getFirst()).getOperands().get(1);
        var remaining = builder.makeCall(GREATER_THAN, builder.makeInputRef(id.getType(), 0), parameter);

        var skipped = or.bind(new Object[]{true, 10});
        assertNull(skipped.getCondition());
        assertEquals(10, skipped.value(parameter));
        assertEquals(remaining, and.bind(new Object[]{true, 10}).getCondition());
        for (Boolean value : new Boolean[]{false, null}) {
            var active = or.bind(new Object[]{value, 20});
            assertEquals(remaining, active.getCondition());
            assertEquals(20, active.value(parameter));
            assertTrue(and.bind(new Object[]{value, 20}).matchesNothing());
        }
    }

    @Test
    void preservesUnknownUnderNotAndNestedConnectives() {
        var other = builder.makeCall(LESS_THAN, id, builder.makeExactLiteral(BigDecimal.valueOf(20)));
        var and = plan(builder.makeCall(AND, builder.makeCall(OR, flag, remote), other));
        var or = plan(builder.makeCall(OR, builder.makeCall(AND, flag, remote), other));
        assertEquals(plan(other).condition(), and.bind(new Object[]{true}).getCondition());
        assertEquals(plan(other).condition(), or.bind(new Object[]{false}).getCondition());
        assertEquals(plan(builder.makeCall(AND, remote, other)).condition(), and.bind(new Object[]{false}).getCondition());
        assertEquals(plan(builder.makeCall(OR, remote, other)).condition(), or.bind(new Object[]{true}).getCondition());

        var notOr = plan(builder.makeCall(NOT, builder.makeCall(OR, flag, remote)));
        var notAnd = plan(builder.makeCall(NOT, builder.makeCall(AND, flag, remote)));
        assertTrue(notOr.bind(new Object[]{null}).getCondition().isAlwaysFalse());
        assertEquals(plan(builder.makeCall(NOT, remote)).condition(), notAnd.bind(new Object[]{null}).getCondition());
        var bothTrue = plan(builder.makeCall(AND, builder.makeCall(OR, flag, remote),
                builder.makeCall(OR, flag, other)));
        assertSame(BoundFilter.ALL, bothTrue.bind(new Object[]{true}));
        var bothFalse = plan(builder.makeCall(OR, builder.makeCall(AND, flag, remote),
                builder.makeCall(AND, flag, other)));
        assertTrue(bothFalse.bind(new Object[]{false}).getCondition().isAlwaysFalse());
    }

    @Test
    void keepsNullableResultWhenADocumentPredicateIsNullable() {
        var nullableId = builder.makeInputRef(types.createTypeWithNullability(id.getType(), true), 2);
        var other = builder.makeCall(LESS_THAN, nullableId, builder.makeExactLiteral(BigDecimal.valueOf(20)));
        var guarded = plan(builder.makeCall(AND, builder.makeCall(OR, flag, remote), other));
        var bound = guarded.bind(new Object[]{false}).getCondition();

        assertTrue(bound.getType().isNullable());
        assertEquals(plan(builder.makeCall(AND, remote, other)).condition(), bound);
    }

    @Test
    void sharesComputedParametersAndRebasesOnlyDocumentFields() {
        var value = builder.makeInputRef(id.getType(), 0);
        var plus = builder.makeCall(PLUS, value, builder.makeExactLiteral(BigDecimal.ONE));
        var comparison = (RexCall) builder.makeCall(EQUALS, id, plus);
        var plan = new LookupFilterPlan(builder.makeCall(OR, comparison,
                builder.makeCall(LESS_THAN, id, plus)), 1, List.of(comparison));
        assertEquals(1, plan.extraCount());
        var field = builder.makeInputRef(id.getType(), 0);
        var param = builder.makeDynamicParam(plus.getType(), 0);
        var equality = builder.makeCall(EQUALS, field, param);
        assertEquals(builder.makeCall(OR, equality, builder.makeCall(LESS_THAN, field, param)), plan.condition());
        assertEquals(List.of(equality), plan.projects());
        var firstRow = plan.bind(new Object[]{1, 2});
        var secondRow = plan.bind(new Object[]{3, 4});
        assertEquals(2, firstRow.value(param));
        assertEquals(4, secondRow.value(param));
    }

    @Test
    void bindsSparseColumnsAndComputedSlotsEvenAfterTheFirstGuardDisappears() {
        var category = builder.makeInputRef(id.getType(), 2);
        var price = builder.makeInputRef(id.getType(), 5);
        var product = builder.makeInputRef(id.getType(), 4);
        var skip = builder.makeCall(EQUALS, category, builder.makeExactLiteral(BigDecimal.ZERO));
        var budget = builder.makeCall(MULTIPLY, id, builder.makeExactLiteral(BigDecimal.TEN));
        var predicate = builder.makeCall(AND,
                builder.makeCall(OR, skip, builder.makeCall(EQUALS, product, category)),
                builder.makeCall(LESS_THAN, price, budget));
        var plan = new LookupFilterPlan(predicate, 4, List.of());
        assertEquals(2, plan.extraCount());
        var first = plan.bind(new Object[]{"unused", 5, 0, null, true, 50});
        var second = plan.bind(new Object[]{"unused", 8, 7, null, false, 80});
        var range = assertInstanceOf(RexCall.class, first.getCondition());
        var limit = assertInstanceOf(RexDynamicParam.class, range.getOperands().get(1));
        assertEquals(builder.makeCall(LESS_THAN, builder.makeInputRef(price.getType(), 1), limit), range);
        assertEquals(50, first.value(limit));
        assertEquals(80, second.value(limit));

        var both = assertInstanceOf(RexCall.class, second.getCondition());
        var equality = assertInstanceOf(RexCall.class, both.getOperands().getFirst());
        var selected = assertInstanceOf(RexDynamicParam.class, equality.getOperands().get(1));
        assertEquals(builder.makeCall(EQUALS, builder.makeInputRef(product.getType(), 0), selected), equality);
        assertEquals(builder.makeCall(AND, equality, range), both);
        assertEquals(7, second.value(selected));
    }

    @Test
    void leavesBooleanComparisonParametersIntactIncludingNull() {
        var active = builder.makeInputRef(flag.getType(), 1);
        var plan = plan(builder.makeCall(EQUALS, active, flag));
        var param = ((RexCall) plan.condition()).getOperands().get(1);
        for (Boolean value : new Boolean[]{true, false, null}) {
            var filter = plan.bind(new Object[]{value});
            assertSame(plan.condition(), filter.getCondition());
            assertEquals(value, filter.value(param));
        }
    }

    @Test
    void rejectsExternalParametersAndDynamicFunctionsBeforeBinding() {
        var external = builder.makeDynamicParam(id.getType(), 0);
        assertThrows(IllegalArgumentException.class, () -> plan(builder.makeCall(EQUALS, id, external)));
        var random = builder.makeCall(RAND);
        assertThrows(IllegalArgumentException.class, () -> plan(builder.makeCall(GREATER_THAN, id, random)));
    }

    @Test
    void bindsArraysWithoutExpandingElements() {
        var array = builder.makeInputRef(types.createArrayType(id.getType(), -1), 0);
        var plan = plan(builder.makeCall(EQUALS, builder.makeInputRef(array.getType(), 1), array));
        assertEquals(0, plan.extraCount());
        var param = ((RexCall) plan.condition()).getOperands().get(1);
        var ids = List.of(1, 2, 3);
        assertSame(ids, plan.bind(new Object[]{ids}).value(param));
        assertNull(plan.bind(new Object[]{null}).value(param));
    }
}
