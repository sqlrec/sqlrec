package com.sqlrec.connectors.milvus.filter;

import com.sqlrec.common.schema.FieldSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class MilvusFilterCompatibilityTest {

    private RexBuilder rexBuilder;
    private RelDataTypeFactory typeFactory;

    @BeforeEach
    public void setUp() {
        typeFactory = new JavaTypeFactoryImpl();
        rexBuilder = new RexBuilder(typeFactory);
    }

    @Test
    public void testBuildMilvusFilterExpression_NullCondition() {
        Object[] leftValue = new Object[]{"value1", 123};
        List<String> rightFieldNames = Arrays.asList("field1", "field2");

        assertThrows(IllegalArgumentException.class,
                () -> JoinFilterFixture.render(null, leftValue, rightFieldNames));
    }

    @Test
    public void testBuildMilvusFilterExpression_NullLeftValue() {
        RexInputRef leftRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexInputRef rightRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, leftRef, rightRef);
        List<String> rightFieldNames = Arrays.asList("field1", "field2");

        String result = JoinFilterFixture.render(filterCondition, null, rightFieldNames);
        assertEquals("field1 == field2", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleEquals() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createEqualsCondition(0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category == \"category1\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleGreaterThan() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonCondition(SqlStdOperatorTable.GREATER_THAN, 1, 3);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("price < 100", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleLessThan() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonCondition(SqlStdOperatorTable.LESS_THAN, 1, 3);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("price > 100", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleGreaterThanOrEqual() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonCondition(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, 1, 3);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("price <= 100", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleLessThanOrEqual() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonCondition(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, 1, 3);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("price >= 100", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_SimpleNotEquals() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonCondition(SqlStdOperatorTable.NOT_EQUALS, 0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category != \"category1\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_AndCondition() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode leftCond = createEqualsCondition(0, 2);
        RexNode rightCond = createComparisonCondition(SqlStdOperatorTable.GREATER_THAN, 1, 3);
        RexNode andCondition = rexBuilder.makeCall(SqlStdOperatorTable.AND, leftCond, rightCond);

        String result = JoinFilterFixture.render(andCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("(category == \"category1\" and price < 100)", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_OrCondition() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode leftCond = createEqualsCondition(0, 2);
        RexNode rightCond = createEqualsCondition(0, 3);
        RexNode orCondition = rexBuilder.makeCall(SqlStdOperatorTable.OR, leftCond, rightCond);

        String result = JoinFilterFixture.render(orCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("(category == \"category1\" or price == \"category1\")", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_RightFieldWithLiteral() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexInputRef fieldRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 2);
        RexNode literal = rexBuilder.makeLiteral("test_value", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, fieldRef, literal);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertEquals("category == \"test_value\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_LiteralWithRightField() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode literal = rexBuilder.makeLiteral("test_value", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexInputRef fieldRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 3);
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, literal, fieldRef);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertEquals("\"test_value\" == price", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_RightFieldToRightField() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexInputRef leftFieldRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 2);
        RexInputRef rightFieldRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 3);
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, leftFieldRef, rightFieldRef);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category == price", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_ReversedOperands() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createComparisonConditionReversed(SqlStdOperatorTable.GREATER_THAN, 0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category > \"category1\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_IntegerValue() {
        Object[] leftValue = new Object[]{12345, 100};
        List<String> rightFieldNames = Arrays.asList("user_id", "price");

        RexNode filterCondition = createEqualsCondition(0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("user_id == 12345", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_ComplexAndOrCondition() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode cond1 = createEqualsCondition(0, 2);
        RexNode cond2 = createComparisonCondition(SqlStdOperatorTable.GREATER_THAN, 1, 3);
        RexNode andCond = rexBuilder.makeCall(SqlStdOperatorTable.AND, cond1, cond2);

        RexNode cond3 = createEqualsCondition(1, 3);
        RexNode orCond = rexBuilder.makeCall(SqlStdOperatorTable.OR, andCond, cond3);

        String result = JoinFilterFixture.render(orCond, leftValue, rightFieldNames);

        assertEquals("((category == \"category1\" and price < 100) or price == 100)", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_LeftFieldOnlyCondition() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexInputRef leftFieldRef1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexInputRef leftFieldRef2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 1);
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, leftFieldRef1, leftFieldRef2);

        assertThrows(IllegalArgumentException.class,
                () -> JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames));
    }

    private RexNode createEqualsCondition(int leftIndex, int rightIndex) {
        RexInputRef leftRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), leftIndex);
        RexInputRef rightRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), rightIndex);
        return rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, leftRef, rightRef);
    }

    private RexNode createComparisonCondition(SqlOperator op, int leftIndex, int rightIndex) {
        RexInputRef leftRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), leftIndex);
        RexInputRef rightRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), rightIndex);
        return rexBuilder.makeCall(op, leftRef, rightRef);
    }

    private RexNode createComparisonConditionReversed(SqlOperator op, int leftIndex, int rightIndex) {
        RexInputRef leftRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), rightIndex);
        RexInputRef rightRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), leftIndex);
        return rexBuilder.makeCall(op, leftRef, rightRef);
    }

    // --- Milvus filter tests ---

    private List<FieldSchema> milvusFieldSchemas = Arrays.asList(
            new FieldSchema("id", "INTEGER"),
            new FieldSchema("name", "VARCHAR"),
            new FieldSchema("age", "INTEGER")
    );

    @Test
    public void testGetMilvusFilterSqlString_Empty() {
        assertEquals("", MilvusFilterBuilder.buildScanFilter(Collections.emptyList(), milvusFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_Null() {
        assertEquals("", MilvusFilterBuilder.buildScanFilter((List<RexNode>) null, milvusFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_Equals() {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexLiteral literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("id == 1", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_StringEquals() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Bob", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"Bob\"", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_GreaterThan() {
        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(25));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ref2, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("age > 25", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_LessThan() {
        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(30));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, ref2, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("age < 30", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_GreaterThanOrEqual() {
        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(25));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, ref2, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("age >= 25", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_LessThanOrEqual() {
        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(60));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, ref2, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("age <= 60", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_NotEquals() {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.NOT_EQUALS, ref0, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("id != 1", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_AndCondition() {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new java.math.BigDecimal(2));
        RexNode cond1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal2 = rexBuilder.makeLiteral("Bob", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode cond2 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal2);

        RexNode andFilter = rexBuilder.makeCall(SqlStdOperatorTable.AND, cond1, cond2);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(andFilter), milvusFieldSchemas);
        assertEquals("(id == 2) AND (name == \"Bob\")", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_OrCondition() {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new java.math.BigDecimal(1));
        RexNode cond1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal2 = rexBuilder.makeLiteral("Alice", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode cond2 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal2);

        RexNode orFilter = rexBuilder.makeCall(SqlStdOperatorTable.OR, cond1, cond2);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(orFilter), milvusFieldSchemas);
        assertEquals("(id == 1) OR (name == \"Alice\")", result);
    }

    @Test
    public void rejectsUnsupportedCompoundChild() {
        RexInputRef id = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexInputRef name = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode supported = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                id,
                rexBuilder.makeExactLiteral(new java.math.BigDecimal(1)));
        RexNode unsupported = rexBuilder.makeCall(
                SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(
                        SqlStdOperatorTable.EQUALS,
                        name,
                        rexBuilder.makeLiteral("Bob")));

        RexNode andFilter = rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, unsupported);
        RexNode orFilter = rexBuilder.makeCall(SqlStdOperatorTable.OR, supported, unsupported);

        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(
                        Collections.singletonList(andFilter), milvusFieldSchemas));
        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(
                        Collections.singletonList(orFilter), milvusFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_MultipleFilters() {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal = rexBuilder.makeExactLiteral(new java.math.BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Arrays.asList(filter), milvusFieldSchemas);
        assertEquals("id == 1", result);
    }

    // --- Milvus special character escaping tests ---

    @Test
    public void testGetMilvusFilterSqlString_StringWithDoubleQuote() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Tom\"in", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"Tom\\\"in\"", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_StringWithBackslash() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("C:\\path", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"C:\\\\path\"", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_StringWithBothSpecialChars() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("a\"b\\c", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"a\\\"b\\\\c\"", result);
    }

    @Test
    public void testGetMilvusFilterSqlString_StringWithoutSpecialChars() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("plain_value", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"plain_value\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_StringWithDoubleQuote() {
        Object[] leftValue = new Object[]{"Tom\"in", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createEqualsCondition(0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category == \"Tom\\\"in\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_StringWithBackslash() {
        Object[] leftValue = new Object[]{"C:\\path", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createEqualsCondition(0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category == \"C:\\\\path\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_StringWithBothSpecialChars() {
        Object[] leftValue = new Object[]{"a\"b\\c", 100};
        List<String> rightFieldNames = Arrays.asList("category", "price");

        RexNode filterCondition = createEqualsCondition(0, 2);

        String result = JoinFilterFixture.render(filterCondition, leftValue, rightFieldNames);

        assertNotNull(result);
        assertEquals("category == \"a\\\"b\\\\c\"", result);
    }

    // --- Milvus field name validation tests ---

    @Test
    public void testGetMilvusFilterSqlString_RejectsUnsafeFieldName() {
        // Milvus filter syntax has no identifier quoting, so a field name that could
        // inject expression syntax must be rejected instead of being inlined.
        List<FieldSchema> evilSchemas = Arrays.asList(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema("name\" or \"1\" == \"1", "VARCHAR")
        );
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Bob", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        assertThrows(IllegalArgumentException.class,
                () -> MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), evilSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_RejectsNullFieldName() {
        List<FieldSchema> evilSchemas = Arrays.asList(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema(null, "VARCHAR")
        );
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Bob", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        assertThrows(IllegalArgumentException.class,
                () -> MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), evilSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_AcceptsSafeFieldName() {
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Bob", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal);

        String result = MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas);
        assertEquals("name == \"Bob\"", result);
    }

    @Test
    public void testBuildMilvusFilterExpression_RejectsUnsafeFieldName() {
        Object[] leftValue = new Object[]{"category1", 100};
        List<String> evilFieldNames = Arrays.asList("category", "price or true");

        RexNode filterCondition = createEqualsCondition(0, 2);

        assertThrows(IllegalArgumentException.class,
                () -> JoinFilterFixture.render(filterCondition, leftValue, evilFieldNames));
    }

    @Test
    public void testGetMilvusFilterSqlString_ArrayContains() {
        List<FieldSchema> arrayFieldSchemas = Collections.singletonList(
                new FieldSchema("tags", "ARRAY")
        );
        RexInputRef tagsRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexNode literal = rexBuilder.makeLiteral("a", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(ARRAY_CONTAINS, tagsRef, literal);

        assertEquals("array_contains(tags, \"a\")",
                MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), arrayFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_ArrayContainsWithArrayConstructor() {
        List<FieldSchema> arrayFieldSchemas = Collections.singletonList(
                new FieldSchema("tags", "ARRAY")
        );
        RexInputRef tagsRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexNode elem1 = rexBuilder.makeLiteral("a", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode elem2 = rexBuilder.makeLiteral("b\"", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode array = rexBuilder.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, elem1, elem2);
        RexNode filter = rexBuilder.makeCall(ARRAY_CONTAINS, tagsRef, array);

        // array elements keep Milvus string escaping inside the [...] constructor
        assertEquals("array_contains(tags, [\"a\", \"b\\\"\"])",
                MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), arrayFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_DoesNotMatchArrayFunctionByPrefix() {
        List<FieldSchema> arrayFieldSchemas = Collections.singletonList(
                new FieldSchema("tags", "ARRAY")
        );
        RexInputRef tagsRef = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexNode literal = rexBuilder.makeLiteral(
                "a", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(ARRAY_CONTAINS_EXTRA, tagsRef, literal);

        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(
                        Collections.singletonList(filter), arrayFieldSchemas));
    }

    @Test
    public void testGetMilvusFilterSqlString_NullLiteral() {
        // null literals must render without NPE (previously crashed on getValue().toString())
        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode nullLiteral = rexBuilder.makeNullLiteral(typeFactory.createSqlType(SqlTypeName.VARCHAR));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, nullLiteral);

        assertEquals("name == null",
                MilvusFilterBuilder.buildScanFilter(Collections.singletonList(filter), milvusFieldSchemas));
    }

    @Test
    public void testBuildMilvusFilterExpression_RejectsUnsupportedCompoundChild() {
        RexInputRef leftRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexInputRef rightRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 1);
        RexNode supported = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, leftRef, rightRef);
        RexNode unsupported = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, rightRef,
                rexBuilder.makeExactLiteral(new java.math.BigDecimal(1)));
        RexNode filterCondition = rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, unsupported);

        assertThrows(IllegalArgumentException.class, () -> JoinFilterFixture.render(
                filterCondition, new Object[]{1}, Collections.singletonList("value")));
    }

    @Test
    public void testBuildMilvusFilterExpression_MixedJoinConjunction() {
        RexInputRef leftCategory = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        RexInputRef rightId = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.INTEGER), 1);
        RexInputRef rightCategory = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.VARCHAR), 2);
        RexNode correlated = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS, rightCategory, leftCategory);
        RexNode rightOnly = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                rightId,
                rexBuilder.makeExactLiteral(new java.math.BigDecimal(10)));
        RexNode condition = rexBuilder.makeCall(
                SqlStdOperatorTable.AND, correlated, rightOnly);

        assertTrue(JoinFilterFixture.supports(condition, 1, 2));
        assertEquals(
                "(category == \"book\" and id > 10)",
                JoinFilterFixture.render(
                        condition,
                        new Object[]{"book"},
                        Arrays.asList("id", "category")));
    }

    @Test
    public void testBuildMilvusFilterExpression_CorrelatedArrayCondition() {
        RexInputRef leftTags = rexBuilder.makeInputRef(
                typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.VARCHAR), -1),
                0);
        RexInputRef rightTags = rexBuilder.makeInputRef(
                typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.VARCHAR), -1),
                1);
        RexNode condition = rexBuilder.makeCall(
                ARRAY_CONTAINS_ALL, rightTags, leftTags);

        assertTrue(JoinFilterFixture.supports(condition, 1, 1));
        assertEquals(
                "ARRAY_CONTAINS_ALL(tags, [\"Action\", \"Drama\"])",
                JoinFilterFixture.render(
                        condition,
                        new Object[]{Arrays.asList("Action", "Drama")},
                        Collections.singletonList("tags")));
    }

    @Test
    void distinguishesNullArrayFromEmptyOrUnexpectedArrayValue() {
        var arrayType = typeFactory.createTypeWithNullability(
                typeFactory.createArrayType(typeFactory.createSqlType(SqlTypeName.VARCHAR), -1), true);
        RexNode leftTags = rexBuilder.makeInputRef(arrayType, 0);
        RexNode rightTags = rexBuilder.makeInputRef(arrayType, 1);
        RexNode correlated = rexBuilder.makeCall(ARRAY_CONTAINS_ALL, rightTags, leftTags);
        RexNode nullLiteral = rexBuilder.makeCall(ARRAY_CONTAINS_ALL, rightTags,
                rexBuilder.makeNullLiteral(arrayType));
        List<String> rightFields = List.of("tags");

        assertNull(JoinFilterFixture.render(correlated, new Object[]{null}, rightFields));
        assertNull(JoinFilterFixture.render(nullLiteral, new Object[]{null}, rightFields));
        assertEquals("tags IS NOT NULL",
                JoinFilterFixture.render(correlated, new Object[]{List.of()}, rightFields));
        var negated = rexBuilder.makeCall(SqlStdOperatorTable.NOT, correlated);
        assertNull(JoinFilterFixture.render(negated, new Object[]{List.of()}, rightFields));
        assertNull(JoinFilterFixture.render(negated, new Object[]{null}, rightFields));
        assertEquals("(tags IS NOT NULL and not (ARRAY_CONTAINS_ALL(tags, [\"book\"])))",
                JoinFilterFixture.render(negated, new Object[]{List.of("book")}, rightFields));
        assertThrows(IllegalArgumentException.class,
                () -> JoinFilterFixture.render(correlated, new Object[]{"unexpected"}, rightFields));
    }

    @Test
    void resolvesNullElementArgumentOfArrayContainsToNoMatches() {
        var stringType = typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.VARCHAR), true);
        RexNode leftTag = rexBuilder.makeInputRef(stringType, 0);
        RexNode rightTags = rexBuilder.makeInputRef(typeFactory.createArrayType(stringType, -1), 1);
        RexNode condition = rexBuilder.makeCall(ARRAY_CONTAINS, rightTags, leftTag);

        assertNull(JoinFilterFixture.render(condition, new Object[]{null}, List.of("tags")));
    }

    @Test
    public void testCanBuildMilvusJoinFilter_RejectsRightFieldArrayArgument() {
        RexInputRef rightTags = rexBuilder.makeInputRef(
                typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.VARCHAR), -1),
                1);
        RexInputRef anotherRightTags = rexBuilder.makeInputRef(
                typeFactory.createArrayType(
                        typeFactory.createSqlType(SqlTypeName.VARCHAR), -1),
                2);
        RexNode condition = rexBuilder.makeCall(
                ARRAY_CONTAINS_ALL, rightTags, anotherRightTags);

        assertFalse(JoinFilterFixture.supports(condition, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> JoinFilterFixture.render(
                condition,
                new Object[]{Collections.singletonList("Action")},
                Arrays.asList("tags", "other_tags")));
    }

    @Test
    void resolvesLeftInputInsideJoinArrayAndRejectsItInScanArray() {
        var stringType = typeFactory.createSqlType(SqlTypeName.VARCHAR);
        RexNode leftTag = rexBuilder.makeInputRef(stringType, 0);
        RexNode tags = rexBuilder.makeInputRef(typeFactory.createArrayType(stringType, -1), 1);
        RexNode array = rexBuilder.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
                leftTag, rexBuilder.makeLiteral("fixed", stringType, false));
        RexNode condition = rexBuilder.makeCall(ARRAY_CONTAINS_ALL, tags, array);

        assertTrue(JoinFilterFixture.supports(condition, 1, 1));
        assertEquals("ARRAY_CONTAINS_ALL(tags, [\"left\", \"fixed\"])",
                JoinFilterFixture.render(condition, new Object[]{"left"}, List.of("tags")));
        assertThrows(UnsupportedOperationException.class,
                () -> MilvusFilterBuilder.buildScanFilter(List.of(condition),
                        List.of(new FieldSchema("tag", "STRING"), new FieldSchema("tags", "ARRAY<STRING>"))));
    }

    @Test
    public void testCanBuildMilvusJoinFilter_RejectsMixedOr() {
        RexInputRef leftId = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexInputRef rightId = rexBuilder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.INTEGER), 1);
        RexNode leftOnly = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                leftId,
                rexBuilder.makeExactLiteral(java.math.BigDecimal.ZERO));
        RexNode rightOnly = rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                rightId,
                rexBuilder.makeExactLiteral(java.math.BigDecimal.ZERO));

        assertFalse(JoinFilterFixture.supports(
                rexBuilder.makeCall(SqlStdOperatorTable.OR, leftOnly, rightOnly),
                1,
                1));
    }

    @Test
    void excludesStringsWithEscapingAndSqlNullSemantics() {
        var stringType = typeFactory.createSqlType(SqlTypeName.VARCHAR);
        var arrayType = typeFactory.createArrayType(stringType, -1);
        var leftValues = rexBuilder.makeInputRef(arrayType, 0);
        var rightCategory = rexBuilder.makeInputRef(stringType, 2);
        var condition = rexBuilder.makeCall(SqlStdOperatorTable.NOT,
                rexBuilder.makeCall(ARRAY_CONTAINS, leftValues, rightCategory));
        var rightFields = List.of("id", "category");

        assertTrue(JoinFilterFixture.supports(condition, 1, 2));
        assertFalse(JoinFilterFixture.supports(condition, 1, 1));
        assertEquals("category NOT IN [\"a\\\"b\", \"c\\\\d\"]", JoinFilterFixture.render(condition,
                new Object[]{Arrays.asList("a\"b", null, "c\\d", "a\"b")}, rightFields));
        assertEquals("category IS NOT NULL", JoinFilterFixture.render(
                condition, new Object[]{List.of()}, rightFields));
        assertNull(JoinFilterFixture.render(condition, new Object[]{null}, rightFields));
    }

    @Test
    void excludesAnyBlockedTagButDistinguishesEmptyAndNullLists() {
        var arrayType = typeFactory.createArrayType(typeFactory.createSqlType(SqlTypeName.VARCHAR), -1);
        var any = new SqlFunction("ARRAY_CONTAINS_ANY", SqlKind.OTHER_FUNCTION, ReturnTypes.BOOLEAN,
                null, OperandTypes.ANY_ANY, SqlFunctionCategory.USER_DEFINED_FUNCTION);
        var contains = rexBuilder.makeCall(any, rexBuilder.makeInputRef(arrayType, 1),
                rexBuilder.makeInputRef(arrayType, 0));
        var excluded = rexBuilder.makeCall(SqlStdOperatorTable.NOT, contains);
        var fields = List.of("tags");
        assertEquals("(tags IS NOT NULL and not (ARRAY_CONTAINS_ANY(tags, [\"a\", \"b\"])))",
                JoinFilterFixture.render(excluded, new Object[]{List.of("a", "b")}, fields));
        assertEquals("tags IS NOT NULL", JoinFilterFixture.render(excluded, new Object[]{List.of()}, fields));
        assertNull(JoinFilterFixture.render(contains, new Object[]{List.of()}, fields));
        assertNull(JoinFilterFixture.render(excluded, new Object[]{null}, fields));
    }

    /** Stand-in for the sqlrec-udf array_contains function operator. */
    private static final SqlOperator ARRAY_CONTAINS = new SqlFunction(
            "ARRAY_CONTAINS",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.BOOLEAN,
            null,
            OperandTypes.ANY_ANY,
            SqlFunctionCategory.USER_DEFINED_FUNCTION);

    /** Stand-in for the sqlrec-udf array_contains_all function operator. */
    private static final SqlOperator ARRAY_CONTAINS_ALL = new SqlFunction(
            "ARRAY_CONTAINS_ALL",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.BOOLEAN,
            null,
            OperandTypes.ANY_ANY,
            SqlFunctionCategory.USER_DEFINED_FUNCTION);

    /** Name-prefix collision that must not be treated as a Milvus array operator. */
    private static final SqlOperator ARRAY_CONTAINS_EXTRA = new SqlFunction(
            "ARRAY_CONTAINS_EXTRA",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.BOOLEAN,
            null,
            OperandTypes.ANY_ANY,
            SqlFunctionCategory.USER_DEFINED_FUNCTION);
}
