package com.sqlrec.connectors.mongodb.handler;

import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.Filters;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class MongoHandlerBuildQueryTest {

    private RexBuilder rexBuilder;
    private RelDataTypeFactory typeFactory;
    private MongoConfig mongoConfig;

    @BeforeEach
    void setUp() {
        typeFactory = new JavaTypeFactoryImpl();
        rexBuilder = new RexBuilder(typeFactory);

        mongoConfig = new MongoConfig();
        mongoConfig.uri = "mongodb://localhost:27017";
        mongoConfig.database = "testdb";
        mongoConfig.collection = "users";
        mongoConfig.primaryKey = "id";
        mongoConfig.primaryKeyIndex = 0;
        mongoConfig.fieldSchemas = Arrays.asList(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER"),
                new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("dt", "DATE"),
                new FieldSchema("clock", "TIME"),
                new FieldSchema("created", "TIMESTAMP"),
                new FieldSchema("instant", "TIMESTAMP WITH LOCAL TIME ZONE")
        );
    }

    private Bson invokeBuildQuery(List<RexNode> filters) {
        return new MongoFilterTranslator(mongoConfig).buildQuery(filters);
    }

    private BsonDocument toBsonDocument(Bson bson) {
        return bson.toBsonDocument(BsonDocument.class, com.mongodb.MongoClientSettings.getDefaultCodecRegistry());
    }

    private String toJson(Bson bson) {
        return toBsonDocument(bson).toJson();
    }

    // --- Null / Empty ---

    @Test
    void testNullFilters() throws Exception {
        Bson result = invokeBuildQuery(null);
        assertEquals(new BsonDocument(), toBsonDocument(result));
    }

    @Test
    void testEmptyFilters() throws Exception {
        Bson result = invokeBuildQuery(Collections.emptyList());
        assertEquals(new BsonDocument(), toBsonDocument(result));
    }

    // --- EQUALS ---

    @Test
    void testEqualsInteger() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"id\": 1}", json);
    }

    @Test
    void testEqualsString() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal = rexBuilder.makeLiteral("Alice", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"name\": \"Alice\"}", json);
    }

    // --- NOT_EQUALS ---

    @Test
    void testNotEquals() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.NOT_EQUALS, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        assertEquals(toBsonDocument(Filters.and(Filters.ne("id", null), Filters.ne("id", 1L))),
                toBsonDocument(result));
    }

    // --- GREATER_THAN ---

    @Test
    void testGreaterThan() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(25));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$gt\": 25}}", json);
    }

    // --- LESS_THAN ---

    @Test
    void testLessThan() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(30));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$lt\": 30}}", json);
    }

    // --- GREATER_THAN_OR_EQUAL ---

    @Test
    void testGreaterThanOrEqual() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(25));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$gte\": 25}}", json);
    }

    // --- LESS_THAN_OR_EQUAL ---

    @Test
    void testLessThanOrEqual() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(60));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$lte\": 60}}", json);
    }

    // --- IS_NULL ---

    @Test
    void testIsNull() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, ref);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"name\": null}", json);
    }

    // --- IS_NOT_NULL ---

    @Test
    void testIsNotNull() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, ref);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"name\": {\"$ne\": null}}", json);
    }

    // --- AND ---

    @Test
    void testAndCondition() throws Exception {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new BigDecimal(2));
        RexNode cond1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal2 = rexBuilder.makeExactLiteral(new BigDecimal(25));
        RexNode cond2 = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ref2, literal2);

        RexNode andFilter = rexBuilder.makeCall(SqlStdOperatorTable.AND, cond1, cond2);

        Bson result = invokeBuildQuery(Collections.singletonList(andFilter));
        String json = toJson(result);

        assertEquals("{\"$and\": [{\"id\": 2}, {\"age\": {\"$gt\": 25}}]}", json);
    }

    // --- OR ---

    @Test
    void testOrCondition() throws Exception {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode cond1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal2 = rexBuilder.makeLiteral("Alice", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode cond2 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal2);

        RexNode orFilter = rexBuilder.makeCall(SqlStdOperatorTable.OR, cond1, cond2);

        Bson result = invokeBuildQuery(Collections.singletonList(orFilter));
        String json = toJson(result);

        assertEquals("{\"$or\": [{\"id\": 1}, {\"name\": \"Alice\"}]}", json);
    }

    @Test
    void rejectsUnsupportedPredicatesBeforeContactingMongoDB() {
        MongoClient client = mock(MongoClient.class);
        MongoHandler handler = new MongoHandler(mongoConfig);
        handler.setMongoClientForTest(client);
        RexNode id = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode name = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode supported = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, id,
                rexBuilder.makeExactLiteral(BigDecimal.ONE));
        RexNode unsupported = rexBuilder.makeCall(SqlStdOperatorTable.SIMILAR_TO, name, rexBuilder.makeLiteral("A%"));
        RexNode or = rexBuilder.makeCall(SqlStdOperatorTable.OR, supported, unsupported);
        for (RexNode filter : List.of(unsupported, or,
                rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, unsupported),
                rexBuilder.makeCall(SqlStdOperatorTable.NOT, or),
                rexBuilder.makeCall(SqlStdOperatorTable.AND, supported, or))) {
            assertThrows(UnsupportedOperationException.class, () -> handler.scan(List.of(filter)));
        }
        assertThrows(UnsupportedOperationException.class, () -> handler.scan(List.of(supported, unsupported)));
        verifyNoInteractions(client);
    }

    @Test
    void rejectsComparingRawDatesOrTimesAcrossColumns() {
        for (SqlTypeName type : List.of(SqlTypeName.DATE, SqlTypeName.TIME)) {
            var columnType = typeFactory.createSqlType(type);
            var comparison = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                    rexBuilder.makeInputRef(columnType, 0), rexBuilder.makeInputRef(columnType, 1));
            assertThrows(UnsupportedOperationException.class, () -> invokeBuildQuery(List.of(comparison)));
        }
    }

    @Test
    void dateEqualityMatchesTheWholeUtcDayForNonPrimaryKeyLookups() {
        var type = typeFactory.createSqlType(SqlTypeName.DATE);
        var dt = rexBuilder.makeInputRef(type, 4);
        // KV joins supply an epoch day, including negative values before 1970.
        var day = rexBuilder.makeLiteral(-1, type);
        var equality = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, dt, day);
        var expected = Filters.and(Filters.gte("dt", new Date(-86_400_000L)), Filters.lt("dt", new Date(0)));
        assertEquals(toBsonDocument(expected), toBsonDocument(invokeBuildQuery(List.of(equality))));

        var reversed = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, day, dt);
        assertEquals(toBsonDocument(Filters.gte("dt", new Date(0))),
                toBsonDocument(invokeBuildQuery(List.of(reversed))));
    }

    @Test
    void dateSearchUsesDayBoundariesForPointsAndRanges() {
        RangeSet<DateString> dates = TreeRangeSet.create();
        dates.add(Range.singleton(new DateString("1970-01-01")));
        dates.add(Range.singleton(new DateString("1970-01-03")));
        var firstDay = Filters.and(Filters.gte("dt", new Date(0)), Filters.lt("dt", new Date(86_400_000L)));
        var thirdDay = Filters.and(Filters.gte("dt", new Date(172_800_000L)), Filters.lt("dt", new Date(259_200_000L)));
        assertEquals(toBsonDocument(Filters.or(firstDay, thirdDay)),
                toBsonDocument(inPredicate(SqlTypeName.DATE, 4, dates)));

        RangeSet<DateString> range = TreeRangeSet.create();
        range.add(Range.atMost(new DateString("1970-01-01")));
        assertEquals(toBsonDocument(Filters.lt("dt", new Date(86_400_000L))),
                toBsonDocument(inPredicate(SqlTypeName.DATE, 4, range)));
    }

    @Test
    void timeComparisonUsesMillisecondsWithinTheDay() {
        var time = rexBuilder.makeTimeLiteral(new TimeString("01:02:03").withMillis(456), 3);
        var clock = rexBuilder.makeInputRef(time.getType(), 5);
        var filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, clock, time);
        var conditions = toBsonDocument(invokeBuildQuery(List.of(filter))).getArray("$and");
        assertEquals(toBsonDocument(Filters.ne("clock", null)), conditions.get(0));
        var operands = conditions.get(1).asDocument().getDocument("$expr").getArray("$eq");
        assertEquals(3_723_456, operands.get(1).asInt32().getValue());
        var mod = operands.get(0).asDocument().getArray("$mod");
        assertEquals(86_400_000L, mod.get(1).asNumber().longValue());
        assertTrue(mod.get(0).asDocument().containsKey("$add"));
    }

    @Test
    void timestampsUseBsonDatesAtMillisecondPrecision() {
        var timestamp = new TimestampString("1970-01-01 00:00:01").withMillis(234);
        var local = rexBuilder.makeTimestampLiteral(timestamp, 3);
        var instant = rexBuilder.makeTimestampWithLocalTimeZoneLiteral(timestamp, 3);
        var after = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL,
                rexBuilder.makeInputRef(local.getType(), 6), local);
        var equal = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, instant,
                rexBuilder.makeInputRef(instant.getType(), 7));
        assertEquals(1234L, toBsonDocument(invokeBuildQuery(List.of(after)))
                .getDocument("created").getDateTime("$gte").getValue());
        assertEquals(1234L, toBsonDocument(invokeBuildQuery(List.of(equal)))
                .getDateTime("instant").getValue());
    }

    @Test
    void testLikeAndNotLike() throws Exception {
        RexInputRef nameRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode pattern = rexBuilder.makeLiteral("Al_%", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);

        Bson like = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.LIKE, nameRef, pattern)));
        RexNode likeCall = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, nameRef, pattern);
        Bson notLike = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.NOT, likeCall)));

        assertEquals("^Al..*$", toBsonDocument(like).getRegularExpression("name").getPattern());
        assertEquals("s", toBsonDocument(like).getRegularExpression("name").getOptions());
        assertEquals(toBsonDocument(Filters.and(Filters.ne("name", null), Filters.nor(like))),
                toBsonDocument(notLike));
    }

    @Test
    void testLikeWithEscapeCharacter() throws Exception {
        RexInputRef nameRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode pattern = rexBuilder.makeLiteral("A\\_%", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode escape = rexBuilder.makeLiteral("\\", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, nameRef, pattern, escape);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));

        assertEquals("^A_.*$", toBsonDocument(result).getRegularExpression("name").getPattern());
    }

    @Test
    void testSearchPointSetAndComplement() throws Exception {
        RexInputRef idRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RangeSet<BigDecimal> points = TreeRangeSet.create();
        points.add(Range.singleton(BigDecimal.ONE));
        points.add(Range.singleton(BigDecimal.valueOf(2)));
        Sarg<BigDecimal> inSarg = Sarg.of(RexUnknownAs.UNKNOWN, points);
        Sarg<BigDecimal> notInSarg = Sarg.of(RexUnknownAs.UNKNOWN, points.complement());

        Bson in = invokeBuildQuery(Collections.singletonList(rexBuilder.makeCall(
                SqlStdOperatorTable.SEARCH, idRef,
                rexBuilder.makeSearchArgumentLiteral(inSarg, idRef.getType()))));
        Bson notIn = invokeBuildQuery(Collections.singletonList(rexBuilder.makeCall(
                SqlStdOperatorTable.SEARCH, idRef,
                rexBuilder.makeSearchArgumentLiteral(notInSarg, idRef.getType()))));

        assertEquals("{\"id\": {\"$in\": [1, 2]}}", toJson(in));
        assertEquals(toBsonDocument(Filters.and(Filters.ne("id", null), Filters.nin("id", 1, 2))),
                toBsonDocument(notIn));
    }

    @Test
    void testBetweenAndNotBetweenRewrittenForms() throws Exception {
        RexInputRef ageRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode lower = rexBuilder.makeExactLiteral(BigDecimal.valueOf(18));
        RexNode upper = rexBuilder.makeExactLiteral(BigDecimal.valueOf(30));

        RexNode betweenCall = rexBuilder.makeCall(SqlStdOperatorTable.AND,
                rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, ageRef, lower),
                rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, ageRef, upper));
        RexNode notBetweenCall = rexBuilder.makeCall(SqlStdOperatorTable.OR,
                rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, ageRef, lower),
                rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ageRef, upper));
        Bson between = invokeBuildQuery(Collections.singletonList(betweenCall));
        Bson notBetween = invokeBuildQuery(Collections.singletonList(notBetweenCall));

        assertEquals("{\"$and\": [{\"age\": {\"$gte\": 18}}, {\"age\": {\"$lte\": 30}}]}",
                toJson(between));
        assertEquals("{\"$or\": [{\"age\": {\"$lt\": 18}}, {\"age\": {\"$gt\": 30}}]}",
                toJson(notBetween));
    }

    @Test
    void testBooleanPredicates() throws Exception {
        RexInputRef activeRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.BOOLEAN), 3);

        Bson bareBoolean = invokeBuildQuery(Collections.singletonList(activeRef));
        Bson isFalse = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.IS_FALSE, activeRef)));
        Bson isNotTrue = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_TRUE, activeRef)));

        assertEquals("{\"active\": true}", toJson(bareBoolean));
        assertEquals("{\"active\": false}", toJson(isFalse));
        assertEquals("{\"active\": {\"$ne\": true}}", toJson(isNotTrue));
    }

    @Test
    void testBooleanConstants() throws Exception {
        Bson alwaysTrue = invokeBuildQuery(Collections.singletonList(rexBuilder.makeLiteral(true)));
        Bson alwaysFalse = invokeBuildQuery(Collections.singletonList(rexBuilder.makeLiteral(false)));

        assertEquals(new BsonDocument(), toBsonDocument(alwaysTrue));
        assertEquals("{\"$expr\": false}", toJson(alwaysFalse));
    }

    @Test
    void testDistinctFromAndFieldToFieldComparison() throws Exception {
        RexInputRef idRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexInputRef ageRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode one = rexBuilder.makeExactLiteral(BigDecimal.ONE);

        Bson distinct = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.IS_DISTINCT_FROM, idRef, one)));
        Bson fieldComparison = invokeBuildQuery(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ageRef, idRef)));

        assertEquals("{\"id\": {\"$ne\": 1}}", toJson(distinct));
        assertEquals(toBsonDocument(Filters.and(Filters.ne("age", null), Filters.ne("id", null),
                Filters.expr(new Document("$gt", List.of("$age", "$id"))))), toBsonDocument(fieldComparison));
    }

    @Test
    void inPredicatesPreserveBigintDoubleAndStringValuesInBson() {
        RangeSet<BigDecimal> bigints = TreeRangeSet.create();
        bigints.add(Range.singleton(new BigDecimal("4294967296")));
        bigints.add(Range.singleton(new BigDecimal("4294967297")));
        var ids = toBsonDocument(inPredicate(SqlTypeName.BIGINT, 0, bigints))
                .getDocument("id").getArray("$in");
        assertEquals(List.of(new BsonInt64(4294967296L), new BsonInt64(4294967297L)), ids.getValues());

        RangeSet<BigDecimal> doubles = TreeRangeSet.create();
        doubles.add(Range.singleton(new BigDecimal("18.25")));
        doubles.add(Range.singleton(new BigDecimal("30.5")));
        var ages = toBsonDocument(inPredicate(SqlTypeName.DOUBLE, 2, doubles))
                .getDocument("age").getArray("$in");
        assertEquals(List.of(new BsonDouble(18.25), new BsonDouble(30.5)), ages.getValues());

        RangeSet<NlsString> strings = TreeRangeSet.create();
        strings.add(Range.singleton(rexBuilder.makeLiteral("Alice").getValueAs(NlsString.class)));
        strings.add(Range.singleton(rexBuilder.makeLiteral("Bob").getValueAs(NlsString.class)));
        var names = toBsonDocument(inPredicate(SqlTypeName.VARCHAR, 1, strings))
                .getDocument("name").getArray("$in");
        assertEquals(List.of(new BsonString("Alice"), new BsonString("Bob")), names.getValues());
    }

    @Test
    void decimalComparisonsPreserveScaleInEitherOperandOrder() {
        var amount = new BigDecimal("3.125");
        var value = rexBuilder.makeExactLiteral(amount);
        var field = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.DOUBLE), 2);
        var direct = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, field, value);
        var reversed = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, value, field);

        for (var comparison : List.of(direct, reversed)) {
            var bson = toBsonDocument(invokeBuildQuery(List.of(comparison)));
            assertEquals(new Decimal128(amount), bson.getDocument("age").getDecimal128("$gte").getValue());
        }
    }

    @Test
    void comparingColumnsPreservesTheOperatorAndOperandOrder() {
        var type = typeFactory.createSqlType(SqlTypeName.INTEGER);
        var age = rexBuilder.makeInputRef(type, 2);
        var id = rexBuilder.makeInputRef(type, 0);
        var comparison = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, age, id);
        Bson filter = invokeBuildQuery(List.of(comparison));

        assertEquals(List.of(new BsonString("$age"), new BsonString("$id")),
                toBsonDocument(filter).getArray("$and").get(2).asDocument()
                        .getDocument("$expr").getArray("$lte").getValues());
    }

    private <T extends Comparable<T>> Bson inPredicate(SqlTypeName type, int field, RangeSet<T> values) {
        var ref = rexBuilder.makeInputRef(typeFactory.createSqlType(type), field);
        var sarg = rexBuilder.makeSearchArgumentLiteral(Sarg.of(RexUnknownAs.UNKNOWN, values), ref.getType());
        return invokeBuildQuery(List.of(rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, ref, sarg)));
    }

    @Test
    void testSearchRange() throws Exception {
        RexInputRef ageRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RangeSet<BigDecimal> ranges = TreeRangeSet.create();
        ranges.add(Range.closedOpen(BigDecimal.valueOf(18), BigDecimal.valueOf(30)));
        Sarg<BigDecimal> sarg = Sarg.of(RexUnknownAs.UNKNOWN, ranges);
        RexNode sargLiteral = rexBuilder.makeSearchArgumentLiteral(sarg, ageRef.getType());
        RexNode search = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, ageRef, sargLiteral);

        Bson result = invokeBuildQuery(Collections.singletonList(search));

        assertEquals("{\"$and\": [{\"age\": {\"$gte\": 18}}, {\"age\": {\"$lt\": 30}}]}",
                toJson(result));
    }

    @Test
    void searchCombinesDisjointRangesAndNullWithoutChangingTheirBounds() {
        var age = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RangeSet<BigDecimal> ranges = TreeRangeSet.create();
        ranges.add(Range.closedOpen(BigDecimal.TEN, BigDecimal.valueOf(20)));
        ranges.add(Range.openClosed(BigDecimal.valueOf(21), BigDecimal.valueOf(25)));
        var argument = rexBuilder.makeSearchArgumentLiteral(Sarg.of(RexUnknownAs.TRUE, ranges), age.getType());
        BsonDocument actual = toBsonDocument(invokeBuildQuery(List.of(
                rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, age, argument))));

        assertEquals(BsonDocument.parse("{\"$or\": ["
                + "{\"$and\": [{\"age\": {\"$gte\": 10}}, {\"age\": {\"$lt\": 20}}]},"
                + "{\"$and\": [{\"age\": {\"$gt\": 21}}, {\"age\": {\"$lte\": 25}}]},"
                + "{\"age\": null}]}"), actual);
    }

    @Test
    void testSearchIncludesNullWhenSargRequiresIt() throws Exception {
        RexInputRef ageRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RangeSet<BigDecimal> ranges = TreeRangeSet.create();
        ranges.add(Range.singleton(BigDecimal.valueOf(18)));
        Sarg<BigDecimal> sarg = Sarg.of(RexUnknownAs.TRUE, ranges);
        RexNode search = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, ageRef,
                rexBuilder.makeSearchArgumentLiteral(sarg, ageRef.getType()));

        Bson result = invokeBuildQuery(Collections.singletonList(search));

        assertEquals("{\"$or\": [{\"age\": {\"$in\": [18]}}, {\"age\": null}]}",
                toJson(result));
    }

    @Test
    void negatedAndOnlyRequiresTheFalseBranchToBeNonNull() {
        var age = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        var active = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.BOOLEAN), 3);
        var equal = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, age, rexBuilder.makeExactLiteral(BigDecimal.TEN));
        var isTrue = rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE, active);
        var both = rexBuilder.makeCall(SqlStdOperatorTable.AND, equal, isTrue);
        var not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, both);

        var expected = Filters.or(Filters.and(Filters.ne("age", null), Filters.ne("age", 10L)),
                Filters.ne("active", true));
        assertEquals(toBsonDocument(expected), toBsonDocument(invokeBuildQuery(List.of(not))));
    }

    @Test
    void negatedSearchPreservesTheSpecifiedNullPolicy() {
        var age = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RangeSet<BigDecimal> points = TreeRangeSet.create();
        points.add(Range.singleton(BigDecimal.TEN));
        for (RexUnknownAs nullAs : RexUnknownAs.values()) {
            var arg = rexBuilder.makeSearchArgumentLiteral(Sarg.of(nullAs, points), age.getType());
            var search = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, age, arg);
            var not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, search);
            Bson expected = nullAs == RexUnknownAs.FALSE
                    ? Filters.nin("age", 10)
                    : Filters.and(Filters.ne("age", null), Filters.nin("age", 10));
            assertEquals(toBsonDocument(expected), toBsonDocument(invokeBuildQuery(List.of(not))), nullAs.name());
        }
    }

    @Test
    void negatedDateSearchIncludesNullWhenOriginalSearchTreatsItAsFalse() {
        var date = typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.DATE), true);
        var dt = rexBuilder.makeInputRef(date, 4);
        RangeSet<DateString> days = TreeRangeSet.create();
        days.add(Range.singleton(new DateString("1970-01-01")));
        var arg = rexBuilder.makeSearchArgumentLiteral(Sarg.of(RexUnknownAs.FALSE, days), dt.getType());
        var search = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, dt, arg);
        var not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, search);
        var day = Filters.and(Filters.gte("dt", new Date(0)), Filters.lt("dt", new Date(86_400_000L)));
        var expected = Filters.or(Filters.eq("dt", null), Filters.and(Filters.ne("dt", null), Filters.nor(day)));
        assertEquals(toBsonDocument(expected), toBsonDocument(invokeBuildQuery(List.of(not))));
    }

    @Test
    void nullComparisonRemainsUnknownUnderNot() {
        var age = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        var nil = rexBuilder.makeNullLiteral(age.getType());
        var equal = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, age, nil);
        var not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, equal);
        assertEquals(toBsonDocument(Filters.expr(false)), toBsonDocument(invokeBuildQuery(List.of(not))));
        var name = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        var like = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, name, rexBuilder.makeNullLiteral(name.getType()));
        var notLike = rexBuilder.makeCall(SqlStdOperatorTable.NOT, like);
        assertEquals(toBsonDocument(Filters.expr(false)), toBsonDocument(invokeBuildQuery(List.of(notLike))));

        var distinct = rexBuilder.makeCall(SqlStdOperatorTable.IS_DISTINCT_FROM, age, nil);
        assertEquals(toBsonDocument(Filters.ne("age", null)), toBsonDocument(invokeBuildQuery(List.of(distinct))));
    }

    @Test
    void negatedDateEqualityExcludesMissingAndNullDates() {
        var day = rexBuilder.makeDateLiteral(new DateString("1970-01-01"));
        var dt = rexBuilder.makeInputRef(day.getType(), 4);
        var equal = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, dt, day);
        var not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, equal);
        var expected = Filters.and(Filters.ne("dt", null), Filters.nor(invokeBuildQuery(List.of(equal))));
        assertEquals(toBsonDocument(expected), toBsonDocument(invokeBuildQuery(List.of(not))));
    }

    @Test
    void testNotSimpleComparison() throws Exception {
        RexInputRef ageRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode eighteen = rexBuilder.makeExactLiteral(BigDecimal.valueOf(18));
        RexNode greaterThan = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ageRef, eighteen);
        RexNode not = rexBuilder.makeCall(SqlStdOperatorTable.NOT, greaterThan);

        Bson result = invokeBuildQuery(Collections.singletonList(not));

        assertEquals(toBsonDocument(Filters.lte("age", 18L)), toBsonDocument(result));
    }

    // --- Multiple filters (implicit AND) ---

    @Test
    void testMultipleFilters() throws Exception {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode filter1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal2 = rexBuilder.makeExactLiteral(new BigDecimal(30));
        RexNode filter2 = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, ref2, literal2);

        Bson result = invokeBuildQuery(Arrays.asList(filter1, filter2));
        String json = toJson(result);

        assertEquals("{\"$and\": [{\"id\": 1}, {\"age\": {\"$lt\": 30}}]}", json);
    }

    // --- Reversed operands: literal on left, field on right ---

    @Test
    void testReversedEquals() throws Exception {
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, literal, ref);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"id\": 1}", json);
    }

    @Test
    void testReversedGreaterThan() throws Exception {
        // 25 > age  =>  age < 25
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(25));
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, literal, ref);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$lt\": 25}}", json);
    }

    @Test
    void testReversedLessThan() throws Exception {
        // 30 < age  =>  age > 30
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(30));
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, literal, ref);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        assertEquals("{\"age\": {\"$gt\": 30}}", json);
    }

    // --- Complex nested AND/OR ---

    @Test
    void testComplexNestedAndOr() throws Exception {
        RexInputRef ref0 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal1 = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode cond1 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref0, literal1);

        RexInputRef ref2 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 2);
        RexNode literal2 = rexBuilder.makeExactLiteral(new BigDecimal(25));
        RexNode cond2 = rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ref2, literal2);

        RexNode andCond = rexBuilder.makeCall(SqlStdOperatorTable.AND, cond1, cond2);

        RexInputRef ref1 = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode literal3 = rexBuilder.makeLiteral("Alice", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
        RexNode cond3 = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref1, literal3);

        RexNode orCond = rexBuilder.makeCall(SqlStdOperatorTable.OR, andCond, cond3);

        Bson result = invokeBuildQuery(Collections.singletonList(orCond));
        String json = toJson(result);

        assertEquals("{\"$or\": [{\"$and\": [{\"id\": 1}, {\"age\": {\"$gt\": 25}}]}, {\"name\": \"Alice\"}]}", json);
    }

    // --- Single filter should not wrap in $and ---

    @Test
    void testSingleFilterNoAndWrapper() throws Exception {
        RexInputRef ref = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexNode literal = rexBuilder.makeExactLiteral(new BigDecimal(1));
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, ref, literal);

        Bson result = invokeBuildQuery(Collections.singletonList(filter));
        String json = toJson(result);

        // Single simple filter should produce {id: 1}, not {$and: [{id: 1}]}
        assertEquals("{\"id\": 1}", json);
    }
}
