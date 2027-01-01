package com.sqlrec.connectors.milvus;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.ConnectorSqlMatrix.KeyType;
import com.sqlrec.connectors.milvus.calcite.MilvusCalciteTable;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import com.sqlrec.utils.SqlTestCase;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.HasCollectionReq;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
@Timeout(60)
class MilvusSqlTest {
    private static final String MILVUS_URL =
            "http://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30022";
    private static final String MOVIE_COLLECTION = "sqlrec_calcite_test_"
            + UUID.randomUUID().toString().replace("-", "");
    private static final long TEST_ID_BASE = 9_000_000_000L;
    private static final long VISIBILITY_TIMEOUT_MILLIS = 15_000L;
    private static final long VISIBILITY_POLL_INTERVAL_MILLIS = 100L;
    private static MilvusClientV2 movieClient;
    private static CalciteSchema movieSchema;

    private static final String VECTOR_COLLECTION = "sqlrec_vector_join_" + UUID.randomUUID().toString().replace("-", "");
    private static final String CATEGORY_FILTER = "array_contains(c.genres, q.category)";
    private static final String CATEGORY_REX_FILTER = "array_contains($5, $1)";
    private static final List<Float> X = List.of(1f, 0f, 0f, 0f);
    private static final List<Float> Y = List.of(0f, 1f, 0f, 0f);
    private static final Map<Long, Candidate> CANDIDATES = Map.of(
            101L, new Candidate("Alpha", "book", "archive", X, true, "en", 100, 8, 100),
            102L, new Candidate("Beta", "book", "featured", List.of(.8f, .6f, 0f, 0f), false, "fr", 102, 9, 200),
            201L, new Candidate("Gamma", "movie", "archive", Y, false, null, 300, 7, 400),
            202L, new Candidate("Delta", "movie", "featured", List.of(.6f, .8f, 0f, 0f), true, "en", 202, 7, 300));
    private static final List<VectorQuery> TOP_K_QUERIES = List.of(
            new VectorQuery(1L, "book", List.of(.70710677f, .70710677f, 0f, 0f)),
            new VectorQuery(2L, "movie", X),
            new VectorQuery(3L, "missing", Y));
    private static MilvusClientV2 vectorClient;
    private static CalciteSchema vectorSchema;

    @Test
    void scansAndAppliesScalarAndArrayFilters() throws Exception {
        CalciteSchema schema = movieSchema();
        new SqlTestCase("select id, title from t1 where id = " + (TEST_ID_BASE + 1),
                rows(row(TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta"))).test(schema);
        new SqlTestCase("select id, title from t1 where id = " + (TEST_ID_BASE + 1)
                + " and title = 'SqlRec Coverage Movie Beta'",
                rows(row(TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta"))).test(schema);
        new SqlTestCase("select id, title from t1 where id > " + TEST_ID_BASE
                + " and id <= " + (TEST_ID_BASE + 2) + " order by id",
                rows(
                        row(TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta"),
                        row(TEST_ID_BASE + 2, "SqlRec Coverage Film Gamma"))).test(schema);
        new SqlTestCase("select id from t1 where id >= " + (TEST_ID_BASE + 1)
                + " and id < " + (TEST_ID_BASE + 3) + " order by id",
                rows(row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where (id = " + TEST_ID_BASE
                + " or id = " + (TEST_ID_BASE + 1) + ") and not (id = "
                + (TEST_ID_BASE + 3) + ") order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 1))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4) + " and id <> " + (TEST_ID_BASE + 1) + " order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 2),
                        row(TEST_ID_BASE + 3), row(TEST_ID_BASE + 4))).test(schema);
        new SqlTestCase("select id from t1 where id in (" + TEST_ID_BASE + ", "
                + (TEST_ID_BASE + 2) + ") order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4) + " and id not in (" + TEST_ID_BASE + ", "
                + (TEST_ID_BASE + 2) + ") order by id",
                rows(row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 3),
                        row(TEST_ID_BASE + 4))).test(schema);
        new SqlTestCase("select id from t1 where id between " + (TEST_ID_BASE + 1)
                + " and " + (TEST_ID_BASE + 2) + " order by id",
                rows(row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where id + 1 > " + (TEST_ID_BASE + 1)
                + " and id <= " + (TEST_ID_BASE + 2) + " order by id",
                rows(row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where title like 'SqlRec Coverage Movie %' order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 3))).test(schema);
        new SqlTestCase("select id from t1 where title is null and id between "
                + TEST_ID_BASE + " and " + (TEST_ID_BASE + 4), Collections.emptyList()).test(schema);
        new SqlTestCase("select id from t1 where title is not null and id between "
                + TEST_ID_BASE + " and " + (TEST_ID_BASE + 4) + " order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 2),
                        row(TEST_ID_BASE + 3), row(TEST_ID_BASE + 4))).test(schema);
        new SqlTestCase("select id from t1 where title = 'SqlRec Coverage \"Quoted\"'",
                rows(row(TEST_ID_BASE + 4))).test(schema);
        // Exercises the non-empty match-all predicate used for scans without filters.
        new SqlTestCase("select id from t1 order by id limit 1", rows(row(TEST_ID_BASE))).test(schema);

        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4) + " and array_contains(genres, 'Action') order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4) + " and array_contains(genres, 'Comedy') order by id",
                rows(row(TEST_ID_BASE + 1))).test(schema);
        new SqlTestCase("select id from t1 where id = " + (TEST_ID_BASE + 1)
                + " and array_contains(genres, 'Comedy')",
                rows(row(TEST_ID_BASE + 1))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4)
                + " and array_contains_all(genres, ARRAY['Action', 'Drama']) order by id",
                rows(row(TEST_ID_BASE))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4)
                + " and array_contains_any(genres, ARRAY['Action', 'Comedy']) order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 1), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4)
                + " and array_contains_all(genres, ARRAY['Action']) order by id",
                rows(row(TEST_ID_BASE), row(TEST_ID_BASE + 2))).test(schema);
        new SqlTestCase("select id from t1 where id between " + TEST_ID_BASE + " and "
                + (TEST_ID_BASE + 4)
                + " and array_contains_any(genres, ARRAY['Sci-Fi', 'Thriller']) order by id",
                rows(row(TEST_ID_BASE + 2), row(TEST_ID_BASE + 3))).test(schema);
    }

    @Test
    void joinsRowsByScalarLookupKey() throws Exception {
        CalciteSchema schema = movieSchema();
        new SqlTestCase("select t2.ID, t1.id, t1.title from t2 join t1 on t2.ID = t1.id order by t2.ID",
                rows(
                        row(TEST_ID_BASE, TEST_ID_BASE, "SqlRec Coverage Movie Alpha"),
                        row(TEST_ID_BASE + 1, TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta"),
                        row(TEST_ID_BASE + 2, TEST_ID_BASE + 2, "SqlRec Coverage Film Gamma"))).test(schema);
    }

    @Test
    void plansVectorQueries() throws Exception {
        CalciteSchema schema = movieSchema();
        String query = "select * from t2 join t1 on 1=1 order by ip(t2.embedding, t1.embedding)";
        ConnectorSqlMatrix.assertCannotPlan(schema, query);
        new SqlTestCase("cache table tmp as " + query + " limit 10", null).test(schema);
        new SqlTestCase("select count(*) from tmp", rows(row(15L))).test(schema);
        new SqlTestCase("select * from t2 join t1 on 1=1 order by ip(t2.embedding, t1.embedding) limit 10", null,
                """
                        LogicalSort(sort0=[$8], dir0=[ASC], fetch=[10])
                          LogicalProject(ID=[$0], title=[$1], genres=[$2], embedding=[$3], id0=[$4], title0=[$5], genres0=[$6], embedding0=[$7], EXPR$8=[ip($3, $7)])
                            LogicalJoin(condition=[true], joinType=[inner])
                              LogicalTableScan(table=[[default, t2]])
                              LogicalTableScan(table=[[default, t1]])""",
                """
                        EnumerableCalc(expr#0..8=[{inputs}], proj#0..7=[{exprs}])
                          EnumerableCalc(expr#0..8=[{inputs}], proj#0..8=[{exprs}])
                            SqlrecEnumerableVectorLookupJoin(leftEmbeddingIndex=[3], rightEmbeddingField=[embedding], topKPerLeftRow=[10])
                              EnumerableTableScan(table=[[default, t2]])
                              EnumerableTableScan(table=[[default, t1]])""",
                null).test(schema);
        new SqlTestCase("select t1.* from t2 join t1 on 1=1 order by ip(t2.embedding, t1.embedding) limit 10", null,
                """
                        LogicalSort(sort0=[$4], dir0=[ASC], fetch=[10])
                          LogicalProject(id=[$4], title=[$5], genres=[$6], embedding=[$7], EXPR$4=[ip($3, $7)])
                            LogicalJoin(condition=[true], joinType=[inner])
                              LogicalTableScan(table=[[default, t2]])
                              LogicalTableScan(table=[[default, t1]])""",
                """
                        EnumerableCalc(expr#0..4=[{inputs}], proj#0..3=[{exprs}])
                          EnumerableCalc(expr#0..8=[{inputs}], id=[$t4], title=[$t5], genres=[$t6], embedding=[$t7], EXPR$4=[$t8])
                            SqlrecEnumerableVectorLookupJoin(leftEmbeddingIndex=[3], rightEmbeddingField=[embedding], topKPerLeftRow=[10])
                              EnumerableTableScan(table=[[default, t2]])
                              EnumerableTableScan(table=[[default, t1]])""",
                null).test(schema);
        new SqlTestCase("select t2.ID, t1.id, t1.title from t2 join t1 on 1=1 order by ip(t2.embedding, t1.embedding) limit 10", null,
                """
                        LogicalSort(sort0=[$3], dir0=[ASC], fetch=[10])
                          LogicalProject(ID=[$0], id0=[$4], title=[$5], EXPR$3=[ip($3, $7)])
                            LogicalJoin(condition=[true], joinType=[inner])
                              LogicalTableScan(table=[[default, t2]])
                              LogicalTableScan(table=[[default, t1]])""",
                """
                        EnumerableCalc(expr#0..3=[{inputs}], proj#0..2=[{exprs}])
                          EnumerableCalc(expr#0..8=[{inputs}], ID=[$t0], id0=[$t4], title=[$t5], EXPR$3=[$t8])
                            SqlrecEnumerableVectorLookupJoin(leftEmbeddingIndex=[3], rightEmbeddingField=[embedding], topKPerLeftRow=[10])
                              EnumerableTableScan(table=[[default, t2]])
                              EnumerableTableScan(table=[[default, t1]])""",
                null).test(schema);
        new SqlTestCase("select * from t2 join t1 on 1=1 where t2.title = t1.title order by ip(t2.embedding, t1.embedding) limit 10", rows(),
                """
                        LogicalSort(sort0=[$8], dir0=[ASC], fetch=[10])
                          LogicalProject(ID=[$0], title=[$1], genres=[$2], embedding=[$3], id0=[$4], title0=[$5], genres0=[$6], embedding0=[$7], EXPR$8=[ip($3, $7)])
                            LogicalFilter(condition=[=($1, $5)])
                              LogicalJoin(condition=[true], joinType=[inner])
                                LogicalTableScan(table=[[default, t2]])
                                LogicalTableScan(table=[[default, t1]])""",
                """
                        EnumerableCalc(expr#0..8=[{inputs}], proj#0..7=[{exprs}])
                          EnumerableCalc(expr#0..8=[{inputs}], proj#0..8=[{exprs}])
                            SqlrecEnumerableVectorLookupJoin(pushedFilter=[=($1, $5)], leftEmbeddingIndex=[3], rightEmbeddingField=[embedding], topKPerLeftRow=[10])
                              EnumerableTableScan(table=[[default, t2]])
                              EnumerableTableScan(table=[[default, t1]])""",
                null).test(schema);
        new SqlTestCase("select * from t2 join t1 on 1=1 where t1.id >= 1 order by ip(t2.embedding, t1.embedding) limit 10", null,
                """
                        LogicalSort(sort0=[$8], dir0=[ASC], fetch=[10])
                          LogicalProject(ID=[$0], title=[$1], genres=[$2], embedding=[$3], id0=[$4], title0=[$5], genres0=[$6], embedding0=[$7], EXPR$8=[ip($3, $7)])
                            LogicalFilter(condition=[>=($4, 1)])
                              LogicalJoin(condition=[true], joinType=[inner])
                                LogicalTableScan(table=[[default, t2]])
                                LogicalTableScan(table=[[default, t1]])""",
                """
                        EnumerableCalc(expr#0..8=[{inputs}], proj#0..7=[{exprs}])
                          EnumerableCalc(expr#0..8=[{inputs}], proj#0..8=[{exprs}])
                            SqlrecEnumerableVectorLookupJoin(pushedFilter=[>=($4, 1)], leftEmbeddingIndex=[3], rightEmbeddingField=[embedding], topKPerLeftRow=[10])
                              EnumerableTableScan(table=[[default, t2]])
                              EnumerableTableScan(table=[[default, t1]])""",
                null).test(schema);
        // The vector lookup must apply all right-side filters before selecting top-K for each input.
        new SqlTestCase("select * from t2 join t1 on 1=1 " +
                "where t2.title = t1.title and t1.id + t1.id > 1 " +
                "order by ip(t2.embedding, t1.embedding) limit 10")
                .setExpectedRootCause(new IllegalArgumentException("Unsupported vector lookup filter")).test(schema);
    }

    @Test
    void matchesMovieGenresPerRequest() throws Exception {
        long base = TEST_ID_BASE;
        assertMovieMatches("array_contains(t1.genres, t2.title)", Map.of(
                base, List.of(base, base + 2), base + 1, List.of(base + 1), base + 2, List.of(base + 3)));
        assertMovieMatches("array_contains_all(t1.genres, t2.genres)", Map.of(
                base, List.of(base), base + 1, List.of(base + 1)));
        assertMovieMatches("array_contains_any(t1.genres, t2.genres)", Map.of(
                base, List.of(base, base + 2, base + 4), base + 1, List.of(base + 1),
                base + 2, List.of(base + 2, base + 3)));
    }

    private static void assertMovieMatches(String predicate, Map<Long, List<Long>> expected) throws Exception {
        // All five movies have identical embeddings. Fetch all matches and ignore tie order.
        var hits = search(movieSchema(), "select t2.ID, t1.id as movie_id from t2 join t1 on 1=1 where "
                + predicate + " order by ip(t2.embedding, t1.embedding) limit 5");
        var actual = hits.stream().sorted(Comparator.comparingLong(row -> (Long) row[1]))
                .collect(Collectors.groupingBy(row -> (Long) row[0],
                        Collectors.mapping(row -> (Long) row[1], Collectors.toList())));
        assertEquals(expected, actual, predicate);
    }

    @Test
    void updatesAndDeletesRowsAndReadsBackTheChanges() throws Exception {
        String collection = "sqlrec_movie_crud_" + UUID.randomUUID().toString().replace("-", "");
        MilvusClientV2 client = connect();
        try {
            createMovieCollection(client, collection);
            CalciteSchema schema = seedMovieSchema(collection);
            new SqlTestCase("update t1 set title = 'SqlRec Coverage Movie Beta Updated' where id = "
                    + (TEST_ID_BASE + 1), rows(row(1L))).test(schema);
            new SqlTestCase("select id from t1 where id = " + (TEST_ID_BASE + 1),
                    rows(row(TEST_ID_BASE + 1))).test(schema);
            awaitRowsVisible(schema, "select title from t1 where id = " + (TEST_ID_BASE + 1),
                    rows(row("SqlRec Coverage Movie Beta Updated")));
            new SqlTestCase("select * from t2 join t1 on 1=1 " +
                    "where t2.ID > " + TEST_ID_BASE
                    + " and t1.title = 'SqlRec Coverage Movie Beta Updated' " +
                    "order by ip(t2.embedding, t1.embedding) limit 10", null).test(schema);

            new SqlTestCase("delete from t1 where id = " + (TEST_ID_BASE + 3), rows(row(1L))).test(schema);
            awaitRowsVisible(schema, "select id from t1 where id = " + (TEST_ID_BASE + 3), List.of());
        } finally {
            dropCollection(client, collection);
        }
    }

    @Test
    void adaptsScalarArrayAndVectorColumns() throws Exception {
        List<MilvusScalar> types = List.of(
                new MilvusScalar("tiny", "TINYINT", DataType.Int8, (byte) -128, (byte) 127),
                new MilvusScalar("small", "SMALLINT", DataType.Int16, Short.MIN_VALUE, Short.MAX_VALUE),
                new MilvusScalar("integer", "INT", DataType.Int32, Integer.MIN_VALUE, Integer.MAX_VALUE),
                new MilvusScalar("large", "BIGINT", DataType.Int64, 9_007_199_254_740_993L, -7L),
                new MilvusScalar("single", "FLOAT", DataType.Float, 1.25d, -0.5d),
                new MilvusScalar("double", "DOUBLE", DataType.Double, 3.125d, -2.5d),
                new MilvusScalar("flag", "BOOLEAN", DataType.Bool, true, false),
                new MilvusScalar("code", "CHAR(2)", DataType.VarChar, "AB", "CD"),
                new MilvusScalar("label", "VARCHAR", DataType.VarChar, "电影", ""));

        String collection = "sqlrec_column_types_" + UUID.randomUUID().toString().replace("-", "");
        var milvusFields = new ArrayList<CreateCollectionReq.FieldSchema>();
        milvusFields.add(CreateCollectionReq.FieldSchema.builder().name("id").dataType(DataType.Int64)
                .isPrimaryKey(true).autoID(false).build());
        milvusFields.add(CreateCollectionReq.FieldSchema.builder().name("embedding")
                .dataType(DataType.FloatVector).dimension(4).build());
        var sqlFields = new ArrayList<>(List.of(new FieldSchema("id", "BIGINT"),
                new FieldSchema("embedding", "ARRAY<FLOAT>")));
        List<Object> populated = new ArrayList<>(List.of(1L, List.of(1d, 0d, 0d, 0d)));
        List<Object> empty = new ArrayList<>(List.of(2L, List.of(0d, 1d, 0d, 0d)));

        for (MilvusScalar type : types) {
            String column = type.name() + "_value";
            String array = type.name() + "_values";
            var valueSchema = CreateCollectionReq.FieldSchema.builder().name(column).dataType(type.nativeType())
                    .isNullable(true);
            var arraySchema = CreateCollectionReq.FieldSchema.builder().name(array).dataType(DataType.Array)
                    .elementType(type.nativeType()).maxCapacity(4);
            if (type.nativeType() == DataType.VarChar) {
                valueSchema.maxLength(32);
                arraySchema.maxLength(32);
            }
            milvusFields.add(valueSchema.build());
            milvusFields.add(arraySchema.build());
            sqlFields.add(new FieldSchema(column, type.sqlType()));
            sqlFields.add(new FieldSchema(array, "ARRAY<" + type.sqlType() + ">"));
            populated.add(type.value());
            populated.add(List.of(type.value(), type.otherValue()));
            empty.add(null);
            empty.add(List.of());
        }

        MilvusConfig config = new MilvusConfig();
        config.url = MILVUS_URL;
        config.token = "root:Milvus";
        config.database = "default";
        config.collection = collection;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = sqlFields;
        MilvusClientV2 client = connect();
        try {
            client.createCollection(CreateCollectionReq.builder().databaseName("default").collectionName(collection)
                    .collectionSchema(CreateCollectionReq.CollectionSchema.builder().fieldSchemaList(milvusFields).build())
                    .consistencyLevel(ConsistencyLevel.STRONG)
                    .indexParams(List.of(IndexParam.builder().fieldName("embedding").indexName("embedding")
                            .indexType(IndexParam.IndexType.FLAT).metricType(IndexParam.MetricType.COSINE).build()))
                    .build());
            var table = new MilvusCalciteTable(config);
            var schema = CalciteSchema.createRootSchema(false);
            schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", table);
            List<Object[]> expected = List.of(populated.toArray(), empty.toArray());
            schema.add("typed_input", new CacheTable("typed_input", Linq4j.asEnumerable(expected),
                    table.getRowType(new JavaTypeFactoryImpl()).getFieldList()));

            new SqlTestCase("insert into items select * from typed_input",
                    List.<Object[]>of(new Object[]{2L})).test(schema);
            new SqlTestCase("select * from items order by id", expected).test(schema);
            new SqlTestCase("select * from items where id = 1", expected.subList(0, 1)).test(schema);
        } finally {
            dropCollection(client, collection);
        }
    }

    private record MilvusScalar(String name, String sqlType, DataType nativeType, Object value, Object otherValue) {}

    @Test
    void stringKeysAndTypedRowsSurviveInsertScanUpdateAndDelete() throws Exception {
        MilvusConfig config = new MilvusConfig();
        config.url = MILVUS_URL;
        config.token = "root:Milvus";
        config.database = "default";
        config.collection = "sqlrec_typed_" + UUID.randomUUID().toString().replace("-", "");
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "VARCHAR"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("rating", "DOUBLE"), new FieldSchema("counts", "ARRAY<BIGINT>"),
                new FieldSchema("note", "VARCHAR"), new FieldSchema("embedding", "ARRAY<FLOAT>"));

        MilvusClientV2 client = connect();
        try {
            createTypedCollection(client, config);
            assertTypedRows(config);
        } finally {
            dropCollection(client, config.collection);
        }
    }

    private static void createTypedCollection(MilvusClientV2 client, MilvusConfig config) {
        var collectionSchema = CreateCollectionReq.CollectionSchema.builder().enableDynamicField(false)
                .fieldSchemaList(List.of(
                        CreateCollectionReq.FieldSchema.builder().name("id").dataType(DataType.VarChar)
                                .isPrimaryKey(true).autoID(false).maxLength(64).build(),
                        CreateCollectionReq.FieldSchema.builder().name("active").dataType(DataType.Bool).build(),
                        CreateCollectionReq.FieldSchema.builder().name("rating").dataType(DataType.Double).build(),
                        CreateCollectionReq.FieldSchema.builder().name("counts").dataType(DataType.Array)
                                .elementType(DataType.Int64).maxCapacity(8).build(),
                        CreateCollectionReq.FieldSchema.builder().name("note").dataType(DataType.VarChar)
                                .maxLength(128).isNullable(true).build(),
                        CreateCollectionReq.FieldSchema.builder().name("embedding").dataType(DataType.FloatVector)
                                .dimension(4).build()))
                .build();
        client.createCollection(CreateCollectionReq.builder().databaseName(config.database)
                .collectionName(config.collection).collectionSchema(collectionSchema).consistencyLevel(ConsistencyLevel.STRONG)
                .indexParams(List.of(IndexParam.builder().fieldName("embedding").indexName("embedding")
                        .indexType(IndexParam.IndexType.FLAT).metricType(IndexParam.MetricType.COSINE).build()))
                .build());
    }

    private static void assertTypedRows(MilvusConfig config) throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("items", new MilvusCalciteTable(config));

        new SqlTestCase("""
                insert into items values
                    ('alpha', true, 3.125, array[9007199254740993, -3], null, array[1, 0, 0, 0]),
                    ('movie', false, -0.5, array[0, 2], '电影', array[0, 1, 0, 0])
                """, List.<Object[]>of(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from items where id = 'movie'",
                List.<Object[]>of(new Object[]{"movie", false, -.5d, List.of(0L, 2L), "电影",
                        List.of(0d, 1d, 0d, 0d)})).test(schema);
        new SqlTestCase("select * from items where active = true and rating >= 3.125 and note is null",
                List.<Object[]>of(new Object[]{"alpha", true, 3.125d, List.of(9007199254740993L, -3L), null,
                        List.of(1d, 0d, 0d, 0d)})).test(schema);
        new SqlTestCase("select count(*) from items", List.<Object[]>of(new Object[]{2L})).test(schema);

        new SqlTestCase("update items set active = false, note = 'updated' where id = 'alpha'",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from items where id = 'alpha'",
                List.<Object[]>of(new Object[]{"alpha", false, 3.125d, List.of(9007199254740993L, -3L), "updated",
                        List.of(1d, 0d, 0d, 0d)})).test(schema);
        new SqlTestCase("delete from items where id in ('alpha', 'movie')",
                List.<Object[]>of(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from items", List.of()).test(schema);
    }

    private static CalciteSchema vectorSchema() throws Exception {
        if (vectorSchema != null) {
            return vectorSchema;
        }
        vectorClient = connect();
        var collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .fieldSchemaList(List.of(
                        CreateCollectionReq.FieldSchema.builder().name("id").dataType(DataType.Int64)
                                .isPrimaryKey(true).autoID(false).build(),
                        CreateCollectionReq.FieldSchema.builder().name("title").dataType(DataType.VarChar)
                                .maxLength(64).build(),
                        CreateCollectionReq.FieldSchema.builder().name("genres").dataType(DataType.Array)
                                .elementType(DataType.VarChar).maxCapacity(4).maxLength(32).build(),
                        CreateCollectionReq.FieldSchema.builder().name("embedding").dataType(DataType.FloatVector)
                                .dimension(4).build(),
                        CreateCollectionReq.FieldSchema.builder().name("active").dataType(DataType.Bool).build(),
                        CreateCollectionReq.FieldSchema.builder().name("lang").dataType(DataType.VarChar)
                                .maxLength(16).isNullable(true).build(),
                        CreateCollectionReq.FieldSchema.builder().name("published").dataType(DataType.Int64).build(),
                        CreateCollectionReq.FieldSchema.builder().name("category").dataType(DataType.Int64).build(),
                        CreateCollectionReq.FieldSchema.builder().name("price").dataType(DataType.Int64).build()))
                .build();
        // FLAT provides exact search, and cosine and inner product agree for unit vectors.
        vectorClient.createCollection(CreateCollectionReq.builder().databaseName("default").collectionName(VECTOR_COLLECTION)
                .collectionSchema(collectionSchema).consistencyLevel(ConsistencyLevel.STRONG)
                .indexParams(List.of(IndexParam.builder().fieldName("embedding").indexName("embedding")
                        .indexType(IndexParam.IndexType.FLAT).metricType(IndexParam.MetricType.COSINE).build()))
                .build());

        MilvusConfig config = new MilvusConfig();
        config.url = MILVUS_URL;
        config.token = "root:Milvus";
        config.database = "default";
        config.collection = VECTOR_COLLECTION;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("title", "VARCHAR"),
                new FieldSchema("genres", "ARRAY<VARCHAR>"), new FieldSchema("embedding", "ARRAY<FLOAT>"),
                new FieldSchema("active", "BOOLEAN"), new FieldSchema("lang", "VARCHAR"),
                new FieldSchema("published", "BIGINT"), new FieldSchema("category", "BIGINT"),
                new FieldSchema("price", "BIGINT"));
        Table candidates = new MilvusCalciteTable(config);
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override protected Map<String, Table> getTableMap() {
                return Map.of(
                        "candidates", candidates,
                        "queries", new QueryTable(new Object[]{1L, "book", X}, new Object[]{2L, "movie", Y}),
                        // The global best match belongs to the wrong group for both inputs.
                        "crossed_queries", new QueryTable(new Object[]{1L, "book", Y}, new Object[]{2L, "movie", X}),
                        "mixed_queries", new QueryTable(new Object[]{1L, "book", X},
                                new Object[]{3L, "missing", X}, new Object[]{2L, "movie", Y}),
                        "top_k_queries", new QueryTable(TOP_K_QUERIES.stream().map(VectorQuery::row)
                                .toArray(Object[][]::new)),
                        "nullable_tag_queries", nullableTagQueries(),
                        "excluded_id_queries", excludedIdQueries(),
                        "unmatched_queries", new QueryTable(new Object[]{3L, "missing", X}),
                        "empty_queries", new QueryTable());
            }
        });
        var requestFields = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("embedding", "ARRAY<FLOAT>"),
                new FieldSchema("low_id", "BIGINT"), new FieldSchema("high_id", "BIGINT"),
                new FieldSchema("title_pattern", "VARCHAR"), new FieldSchema("lang", "VARCHAR"),
                new FieldSchema("min_score", "DOUBLE"), new FieldSchema("enabled", "BOOLEAN"),
                new FieldSchema("topics", "ARRAY<VARCHAR>"), new FieldSchema("seen", "ARRAY<BIGINT>"));
        schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false).add("bounded_queries",
                CacheTable.fromRows("bounded_queries", rows(
                        row(1L, X, 102L, 201L, "B%", "en", 0.75d, true, List.of("movie"), List.of(101L)),
                        row(2L, Y, 101L, 102L, "D%", "fr", 0.95d, true, List.of("book"), List.of(201L)),
                        row(3L, X, 101L, 202L, "A%", null, null, false, List.of(), List.of()),
                        row(4L, null, 101L, 202L, "G%", "en", 0.0d, false, null, null)),
                        DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), requestFields).getFieldList()));
        ConnectorSqlMatrix.addProductRequests(schema);
        registerVectorFunctions(schema);
        for (var entry : CANDIDATES.entrySet()) {
            Candidate candidate = entry.getValue();
            String vector = candidate.embedding().stream().map(String::valueOf).collect(Collectors.joining(","));
            String lang = candidate.lang() == null ? "NULL" : sqlString(candidate.lang());
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO candidates VALUES (%d, '%s', ARRAY['%s', '%s'], ARRAY[%s], %s, %s, %d, %d, %d)
                    """.formatted(entry.getKey(), candidate.title(), candidate.genre(), candidate.tag(),
                    vector, candidate.active(), lang, candidate.published(), candidate.category(), candidate.price()), 1L);
        }
        // A strong read also verifies that all four fixture rows were inserted.
        assertEquals(List.of(101L, 102L, 201L, 202L), execute(schema, "SELECT id FROM candidates ORDER BY id")
                .stream().map(row -> ((Number) row[0]).longValue()).toList());
        vectorSchema = schema;
        return schema;
    }

    @AfterAll
    static void dropVectorCollection() {
        dropCollection(vectorClient, VECTOR_COLLECTION);
    }

    @Test
    void topKIsAppliedPerLeftRowAndKeepsTheirCandidatesSeparate() throws Exception {
        List<Object[]> rows = lookup("queries", "", null, 2);
        assertMatches(rows, Map.of(1L, List.of(101L, 102L), 2L, List.of(201L, 202L)));
        assertScores(rows, Map.of(1L, List.of(1d, .8d), 2L, List.of(1d, .8d)));
    }

    @ParameterizedTest(name = "topK={0}, category filter={1}")
    @CsvSource({"1, false", "2, false", "3, false", "6, false", "1, true", "3, true", "6, true"})
    void comparesExactTopKWithBruteForce(int topK, boolean filterByCategory) throws Exception {
        var rows = lookup("top_k_queries", filterByCategory ? CATEGORY_FILTER : "",
                filterByCategory ? CATEGORY_REX_FILTER : null, topK);
        Map<Long, List<Double>> expectedRanks = new HashMap<>();
        for (VectorQuery query : TOP_K_QUERIES) {
            Map<Long, Double> candidateScores = new HashMap<>();
            CANDIDATES.forEach((id, candidate) -> {
                if (!filterByCategory || query.category().equals(candidate.genre())) {
                    candidateScores.put(id, innerProduct(query.embedding(), candidate.embedding()));
                }
            });
            if (!candidateScores.isEmpty()) {
                expectedRanks.put(query.id(), candidateScores.values().stream()
                        .sorted(Comparator.reverseOrder()).limit(topK).toList());
            }

            Set<Long> returnedIds = new HashSet<>();
            for (Object[] row : rows) {
                if (((Number) row[0]).longValue() != query.id()) {
                    continue;
                }
                long candidateId = ((Number) row[1]).longValue();
                assertTrue(returnedIds.add(candidateId), "Duplicate candidate " + candidateId + " for query " + query.id());
                Double expectedScore = candidateScores.get(candidateId);
                assertNotNull(expectedScore, "Unexpected candidate " + candidateId + " for query " + query.id());
                assertEquals(CANDIDATES.get(candidateId).title(), row[2]);
                assertEquals(expectedScore, ((Number) row[3]).doubleValue(), 1e-5);
            }
        }
        // Tied candidates can appear in either order or on either side of the cutoff.
        assertScores(rows, expectedRanks);
    }

    private static double innerProduct(List<Float> left, List<Float> right) {
        double score = 0;
        for (int i = 0; i < left.size(); i++) {
            score += (double) left.get(i) * right.get(i);
        }
        return score;
    }

    // The two requests rank the same four candidates in different orders. Each column
    // below is the expected sequence of IDs for one request, including its cutoff.
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            c.id = 102                                           | 102     | 102
            c.id <> 101                                          | 102 202 | 201 202
            c.id IN (102,201)                                    | 102 201 | 201 102
            c.id IN (1,2,3,4,5,6,7,8,202)                        | 202     | 202
            c.id NOT IN (101,201)                                | 102 202 | 202 102
            c.id = 102 OR c.id = 201                             | 102 201 | 201 102
            c.title IN ('Beta','Delta')                          | 102 202 | 202 102
            c.title = 'Alpha' OR c.title = 'Gamma'               | 101 201 | 201 101
            c.id BETWEEN 102 AND 201                             | 102 201 | 201 102
            c.id >= 102 AND c.id <= 201                          | 102 201 | 201 102
            c.id > 101 AND c.id < 202                            | 102 201 | 201 102
            c.id > 101 AND c.published < 300                     | 102 202 | 202 102
            c.id > c.published                                   | 101     | 101
            c.id + 1 > 201                                       | 202 201 | 201 202
            c.price - q.low_id >= 150                            | 202 201 | 201 202
            c.price * 2 >= 600                                   | 202 201 | 201 202
            MOD(c.id, 2) = 0                                     | 102 202 | 202 102
            c.lang NOT LIKE 'e%'                                 | 102     | 102
            NOT (c.active OR c.title LIKE 'B%')                  | 201     | 201
            CARDINALITY(c.genres) = 2                            | 101 102 | 201 202
            NOT array_contains(c.genres,'featured')               | 101 201 | 201 101
            NOT array_contains_any(c.genres,q.topics)            | 101 102 | 201 202
            NOT array_contains_any(c.genres,ARRAY['featured','book']) | 201 | 201
            NOT array_contains_all(c.genres,ARRAY['book','archive']) | 102 202 | 201 202
            c.id BETWEEN q.low_id AND q.high_id                  | 102 201 | 102 101
            c.id >= q.low_id AND c.id < q.high_id                | 102     | 101
            q.low_id <= c.id AND q.high_id >= c.id               | 102 201 | 102 101
            c.active                                             | 101 202 | 202 101
            c.active = TRUE                                      | 101 202 | 202 101
            NOT c.active                                         | 102 201 | 201 102
            c.lang IS NULL                                       | 201     | 201
            c.lang IS NOT NULL                                   | 101 102 | 202 102
            c.id IS NOT NULL                                     | 101 102 | 201 202
            c.lang <> q.lang                                     | 102     | 202 101
            c.lang = q.lang                                      | 101 202 | 102
            c.lang = 'en'                                        | 101 202 | 202 101
            c.title LIKE 'B%'                                    | 102     | 102
            c.title LIKE q.title_pattern                          | 102     | 202
            c.lang = 'fr' OR c.id = 202                          | 102 202 | 202 102
            (c.lang IS NULL OR c.active) AND c.id <> 101         | 202 201 | 201 202
            array_contains_any(c.genres,q.topics) AND c.id > 101 | 202 201 | 102
            array_contains(c.genres,'featured')                   | 102 202 | 202 102
            array_contains_any(c.genres,ARRAY['book','featured']) | 101 102 | 202 102
            array_contains_all(c.genres,ARRAY['book','archive']) | 101     | 101
            array_contains(ARRAY[102,202],c.id)                  | 102 202 | 202 102
            NOT array_contains(ARRAY[101,201],c.id)              | 102 202 | 202 102
            array_contains(ARRAY[q.low_id,q.high_id],c.id)       | 102 201 | 102 101
            c.lang = q.lang AND c.published >= q.low_id AND array_contains_any(c.genres,q.topics) AND NOT array_contains(q.seen,c.id) | 202 | 102
            """)
    void searchesFilteredCandidatesInRankOrder(String predicate, String first, String second) throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM bounded_queries q JOIN candidates c ON TRUE
                WHERE q.enabled AND (%s)
                ORDER BY similarity DESC LIMIT 2
                """.formatted(predicate));
        assertMatches(hits, Map.of(1L, ids(first), 2L, ids(second)));
        for (var hit : hits) {
            var candidate = CANDIDATES.get((Long) hit[1]);
            var query = (Long) hit[0] == 1L ? X : Y;
            assertEquals(innerProduct(query, candidate.embedding()), (Double) hit[3], 1e-5);
        }
    }

    @Test
    void rejectsEveryCandidateWhenMoreThanTwoGenresAreRequired() throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.id, c.id AS item_id FROM bounded_queries q JOIN candidates c ON TRUE
                WHERE q.enabled AND CARDINALITY(c.genres) > 2
                ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 2
                """);
        assertTrue(hits.isEmpty());
    }

    private static List<Long> ids(String values) {
        return Arrays.stream(values.split(" ")).map(Long::valueOf).toList();
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource(delimiter = '|', textBlock = """
            JOIN candidates c ON TRUE | LIMIT 2
            JOIN candidates c ON 1=1  | LIMIT 2 OFFSET 0
            CROSS JOIN candidates c   | FETCH FIRST 2 ROWS ONLY
            , candidates c            | LIMIT 2
            """)
    void ranksPerRequestWithHiddenReversedScore(String join, String limit) throws Exception {
        var hits = search(vectorSchema(), "SELECT q.id, c.id AS item_id FROM queries q " + join
                + " ORDER BY cosine(c.embedding,q.embedding) DESC " + limit);
        assertEquals(List.of(List.of(1L, 101L), List.of(1L, 102L), List.of(2L, 201L), List.of(2L, 202L)),
                hits.stream().map(hit -> List.of(hit[0], hit[1])).toList());
    }

    @Test
    void rejectsExplicitMetricsWithoutLimit() throws Exception {
        var schema = vectorSchema();
        String from = "SELECT c.id FROM queries q JOIN candidates c ON TRUE ";
        for (String order : List.of("cosine(q.embedding,c.embedding) DESC",
                "inner_product(q.embedding,c.embedding) DESC", "l2(q.embedding,c.embedding) ASC")) {
            ConnectorSqlMatrix.assertCannotPlan(schema, from + "ORDER BY " + order);
            ConnectorSqlMatrix.assertCannotPlan(schema, from + "WHERE c.active ORDER BY " + order);
        }
    }

    @Test
    void usesIndexRankingAndReusesScoresInProjections() throws Exception {
        for (String direction : List.of("ASC", "DESC")) {
            var hits = search(vectorSchema(), """
                    SELECT q.id, c.id AS item_id, c.title, ip(q.embedding,c.embedding) * 2 AS twice
                    FROM queries q JOIN candidates c ON TRUE
                    ORDER BY ip(q.embedding,c.embedding) %s LIMIT 4
                    """.formatted(direction));
            assertMatches(hits, Map.of(1L, List.of(101L, 102L, 202L, 201L),
                    2L, List.of(201L, 202L, 102L, 101L)));
            assertScores(hits, Map.of(1L, List.of(2d, 1.6d, 1.2d, 0d), 2L, List.of(2d, 1.6d, 1.2d, 0d)));
        }
    }

    @Test
    void appliesAllowListBeforeTopKAndHandlesEmptyAndNullLists() throws Exception {
        // Reuse the same lists as allow-lists. Empty and NULL lists match no ID.
        var hits = search(vectorSchema(), """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM excluded_id_queries q JOIN candidates c ON TRUE
                WHERE array_contains(q.excluded_ids, c.id) AND c.id > 100
                ORDER BY similarity DESC LIMIT 1
                """);
        assertMatches(hits, Map.of(1L, List.of(101L), 2L, List.of(201L)));
        assertScores(hits, Map.of(1L, List.of(1d), 2L, List.of(1d)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "CARDINALITY(q.category_ids) = 0 OR array_contains(q.category_ids, c.category)",
            "array_contains(q.category_ids, c.category) OR 0 = CARDINALITY(q.category_ids)"
    })
    void filtersSelectedCategoriesBeforeVectorTopK(String predicate) throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.rid, c.id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM product_requests q JOIN candidates c ON TRUE
                WHERE q.rid <= 6 AND (%s)
                ORDER BY similarity DESC LIMIT 2
                """.formatted(predicate));
        // Neither category 7 item occurs in the unfiltered Top 2. NULL and [999] have no hits.
        assertMatches(hits, Map.of(
                1L, List.of(202L, 201L), 2L, List.of(102L, 202L),
                3L, List.of(101L, 102L), 6L, List.of(102L, 202L)));
    }

    @Test
    void bindsRequestCalculationsBeforeVectorTopKAndPreservesScores() throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.rid, c.id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM search_inputs q JOIN candidates c ON TRUE
                WHERE (q.category_id = 0 OR c.category = q.category_id)
                  AND (q.min_price <= 0 OR c.price >= (q.min_price + 10) * 2)
                  AND c.published >= q.now_ms - q.days * 86400000
                ORDER BY similarity DESC LIMIT 2
                """);
        assertMatches(hits, Map.of(1L, List.of(101L, 102L), 2L, List.of(202L, 201L), 3L, List.of(102L),
                4L, List.of(202L, 201L), 5L, List.of(102L, 202L)));
        assertScores(hits, Map.of(1L, List.of(1d, .8d), 2L, List.of(.6d, 0d), 3L, List.of(.8d),
                4L, List.of(.6d, 0d), 5L, List.of(.8d, .6d)));
    }

    @Test
    void computesStringGuardsAndPatternsFromRequests() throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.rid, c.id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM search_inputs q JOIN candidates c ON TRUE
                WHERE q.lang = '' OR c.lang LIKE LOWER(TRIM(q.lang)) || '%'
                ORDER BY similarity DESC LIMIT 2
                """);
        assertMatches(hits, Map.of(1L, List.of(101L, 102L), 2L, List.of(101L, 202L), 3L, List.of(102L),
                4L, List.of(101L, 202L), 5L, List.of(102L)));
    }

    @Test
    void combinesCategoryAndPriceBoundsIndependently() throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.rid, c.id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM product_requests q JOIN candidates c ON TRUE
                WHERE q.rid IN (3,7,8,9,10,11,12) AND c.active
                  AND (CARDINALITY(q.category_ids) = 0 OR array_contains(q.category_ids, c.category))
                  AND (q.min_price IS NULL OR c.price >= q.min_price)
                  AND (q.max_price IS NULL OR c.price <= q.max_price)
                ORDER BY similarity DESC LIMIT 4
                """);
        // Request 9 has no active category 8 item at or above 200.
        assertMatches(hits, Map.of(3L, List.of(101L, 202L), 7L, List.of(101L),
                8L, List.of(202L), 10L, List.of(101L), 11L, List.of(202L), 12L, List.of(202L)));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            q.enabled OR c.category = 7                          | 101 | 202 | 202
            NOT q.enabled OR c.category = 7                      | 202 | 101 | 202
            c.category = 7 OR q.enabled IS NOT NULL              | 101 | 101 | 202
            (q.enabled AND c.category = 9) OR c.category = 7     | 102 | 202 | 202
            """)
    void evaluatesVectorGuardsForTrueFalseAndNull(String predicate, long on, long off, long unknown) throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.rid, c.id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM product_requests q JOIN candidates c ON TRUE
                WHERE q.rid <= 3 AND (%s)
                ORDER BY similarity DESC LIMIT 1
                """.formatted(predicate));
        assertMatches(hits, Map.of(1L, List.of(on), 2L, List.of(off), 3L, List.of(unknown)));
    }

    @Test
    void resolvesOptionalFiltersPerRequestBeforeTopK() throws Exception {
        String sql = """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM excluded_id_queries q JOIN candidates c ON TRUE
                WHERE (CARDINALITY(q.excluded_ids) = 0 OR array_contains(q.excluded_ids, c.id))
                ORDER BY similarity DESC LIMIT 2
                """;
        // Reuse excluded_ids as an allow-list. Request 3 has no filter, 4 has a NULL list.
        assertMatches(search(vectorSchema(), sql), Map.of(
                1L, List.of(101L), 2L, List.of(201L), 3L, List.of(101L, 102L)));
        String withActive = sql.replace("CARDINALITY", "q.excluded_ids IS NULL OR CARDINALITY")
                .replace("ORDER BY", "AND c.active ORDER BY");
        assertMatches(search(vectorSchema(), withActive), Map.of(
                1L, List.of(101L), 3L, List.of(101L, 202L), 4L, List.of(202L, 101L)));
    }

    @Test
    void combinesOptionalTopicAndLanguageFilters() throws Exception {
        var hits = search(vectorSchema(), """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM bounded_queries q JOIN candidates c ON TRUE
                WHERE (NOT q.enabled OR array_contains_any(c.genres, q.topics))
                  AND (q.lang IS NULL OR c.lang = q.lang)
                ORDER BY similarity DESC LIMIT 2
                """);
        assertMatches(hits, Map.of(1L, List.of(202L), 2L, List.of(102L), 3L, List.of(101L, 102L)));
    }

    @Test
    void combinesVectorFiltersAndUsesTheStrictestThresholdPerInput() throws Exception {
        String sql = """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM bounded_queries q JOIN candidates c ON TRUE
                WHERE cosine(q.embedding,c.embedding) >= q.min_score
                  AND cosine(q.embedding,c.embedding) >= 0.7
                ORDER BY similarity DESC LIMIT 4
                """;
        // Request 3 has a NULL threshold and request 4 has a NULL vector.
        var hits = search(vectorSchema(), sql);
        assertMatches(hits, Map.of(1L, List.of(101L, 102L), 2L, List.of(201L)));
        assertScores(hits, Map.of(1L, List.of(1d, .8d), 2L, List.of(1d)));
        assertMatches(search(vectorSchema(), sql.replace(">= 0.7", ">= 0.9")),
                Map.of(1L, List.of(101L), 2L, List.of(201L)));
        assertTrue(search(vectorSchema(), sql.replace(">= 0.7", ">= 2.0")).isEmpty());

        var filtered = search(vectorSchema(), """
                SELECT q.id, c.id AS item_id, c.title, cosine(q.embedding,c.embedding) AS similarity
                FROM excluded_id_queries q JOIN candidates c ON TRUE
                WHERE q.id <= 2 AND c.id BETWEEN 101 AND 202
                  AND array_contains_any(c.genres, ARRAY[q.category, 'featured'])
                  AND NOT array_contains(q.excluded_ids, c.id)
                  AND cosine(q.embedding,c.embedding) >= 0.7
                ORDER BY similarity DESC LIMIT 1
                """);
        assertMatches(filtered, Map.of(1L, List.of(102L), 2L, List.of(202L)));
        assertScores(filtered, Map.of(1L, List.of(.8d), 2L, List.of(.8d)));
    }

    @Test
    void correlatedFilterIsAppliedBeforeTopK() throws Exception {
        List<Object[]> rows = lookup("crossed_queries", CATEGORY_FILTER, CATEGORY_REX_FILTER, 1);
        assertMatches(rows, Map.of(1L, List.of(102L), 2L, List.of(202L)));
        assertScores(rows, Map.of(1L, List.of(.6d), 2L, List.of(.6d)));
        for (Object[] row : rows) {
            assertEquals(((Number) row[0]).longValue() == 1 ? "book" : "movie",
                    CANDIDATES.get(((Number) row[1]).longValue()).genre());
        }
    }

    @Test
    void correlatedArrayContainsAllFiltersCandidatesBeforeTopK() throws Exception {
        var rows = lookup("queries", "array_contains_all(c.genres, ARRAY[q.category, 'featured'])",
                "array_contains_all($5, ARRAY($1, 'featured':VARCHAR))", 1);
        assertMatches(rows, Map.of(1L, List.of(102L), 2L, List.of(202L)));
        assertScores(rows, Map.of(1L, List.of(.8d), 2L, List.of(.8d)));
    }

    @Test
    void arrayContainsAnyAllowsCandidatesMatchingEitherElementBeforeTopK() throws Exception {
        var rows = lookup("queries", "array_contains_any(c.genres, ARRAY['featured', 'movie'])",
                "array_contains_any($5, ARRAY('featured':VARCHAR, 'movie':VARCHAR))", 1);
        assertMatches(rows, Map.of(1L, List.of(102L), 2L, List.of(201L)));
        assertScores(rows, Map.of(1L, List.of(.8d), 2L, List.of(1d)));
    }

    @Test
    void correlatedArrayFilterAndIdConditionSkipNullTagQuery() throws Exception {
        var rows = lookup("nullable_tag_queries", "array_contains_any(c.genres, q.tags) AND c.id > 101",
                "AND(array_contains_any($5, $1), >($3, 101))", 2);

        assertMatches(rows, Map.of(1L, List.of(102L)));
    }

    @Test
    void correlatedArrayFilterOrIdConditionStillFiltersNullTagQuery() throws Exception {
        var rows = lookup("nullable_tag_queries", "array_contains_any(c.genres, q.tags) OR c.id > 101",
                "OR(array_contains_any($5, $1), >($3, 101))", 2);

        // Candidate 101 has the highest score and only matches the tag branch.
        assertMatches(rows, Map.of(1L, List.of(101L, 102L), 2L, List.of(102L, 202L)));
    }

    @Test
    void excludesIdsBeforeTopKAndStillAppliesOtherFilters() throws Exception {
        var rows = lookup("excluded_id_queries", "NOT array_contains(q.excluded_ids, c.id) AND c.id <> 102",
                "AND(NOT(array_contains($3, $4)), <>($4, 102))", 2);

        assertMatches(rows, Map.of(1L, List.of(202L, 201L), 2L, List.of(202L, 101L),
                3L, List.of(101L, 202L)));
    }

    private static CacheTable excludedIdQueries() {
        return new CacheTable("excluded_id_queries", Linq4j.asEnumerable(new Object[][]{
                {1L, "book", X, List.of(101L)},
                {2L, "movie", Y, List.of(201L)},
                {3L, "book", X, List.of()},
                {4L, "movie", Y, null}
        }), List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"),
                DataTypeUtils.getRelDataTypeField("category", 1, "VARCHAR"),
                DataTypeUtils.getRelDataTypeField("embedding", 2, "ARRAY<FLOAT>"),
                DataTypeUtils.getRelDataTypeField("excluded_ids", 3, "ARRAY<BIGINT>")));
    }

    private static CacheTable nullableTagQueries() {
        return new CacheTable("nullable_tag_queries", Linq4j.asEnumerable(new Object[][]{
                {1L, List.of("book"), X},
                {2L, null, X}
        }), List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"),
                DataTypeUtils.getRelDataTypeField("tags", 1, "ARRAY<VARCHAR>"),
                DataTypeUtils.getRelDataTypeField("embedding", 2, "ARRAY<FLOAT>")));
    }

    @Test
    void scanRejectsPartialOrAndKeepsBothSidesWhenSupported() throws Exception {
        CalciteSchema schema = vectorSchema();
        String sql = """
                SELECT id FROM candidates
                WHERE array_contains(genres, 'featured') OR (CHAR_LENGTH(title) = 5 AND id < 150)
                ORDER BY id
                """;
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        String physical = plan.getPhysicalPlan();
        assertTrue(physical.contains("FilterableTableScan(table=[[default, candidates]]"), physical);
        assertTrue(physical.contains("$condition="), physical);
        assertTrue(physical.contains("CHAR_LENGTH"), physical);
        new SqlTestCase(sql).setExpectedRootCause(new UnsupportedOperationException("CHAR_LENGTH")).test(schema);

        // The supported OR must include Alpha from the second branch as well as both featured rows.
        ConnectorSqlMatrix.check(schema, """
                SELECT id FROM candidates
                WHERE array_contains(genres, 'featured') OR (title = 'Alpha' AND id < 150)
                ORDER BY id
                """, 101L, 102L, 202L);
    }

    @Test
    void vectorLookupRejectsMixedOrWhenItCannotPushTheCompletePredicate() throws Exception {
        CalciteSchema schema = vectorSchema();
        String sql = """
                SELECT c.id FROM queries q JOIN candidates c ON 1=1
                WHERE array_contains(c.genres, q.category) OR CHAR_LENGTH(c.title) = 5
                ORDER BY ip(q.embedding, c.embedding) DESC LIMIT 1
                """;
        for (String query : List.of(sql, "SELECT q.id FROM queries q WHERE q.id IN (" + sql + ")")) {
            new SqlTestCase(query).setExpectedRootCause(new IllegalArgumentException("CHAR_LENGTH")).test(schema);
        }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            ORDER BY cosine(q.embedding,c.embedding) ASC LIMIT 1                        | DESC
            ORDER BY inner_product(q.embedding,c.embedding) ASC LIMIT 1                 | DESC
            ORDER BY l2(q.embedding,c.embedding) DESC LIMIT 1                           | ASC
            ORDER BY cosine(q.embedding,c.embedding) DESC, c.id LIMIT 1                 | one ORDER BY
            ORDER BY ip(q.embedding,c.embedding) LIMIT 1 OFFSET 1                       | OFFSET 0
            WHERE ip(q.embedding,c.embedding) >= 0.5 ORDER BY ip(q.embedding,c.embedding) DESC LIMIT 1 | Use inner_product
            WHERE cosine(q.embedding,c.embedding) <= 0.5 ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 1 | similarity >=
            WHERE l2(q.embedding,c.embedding) >= 1 ORDER BY l2(q.embedding,c.embedding) ASC LIMIT 1 | l2(...) <=
            WHERE cosine(q.embedding,c.embedding) > 0.5 ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 1 | Unsupported vector
            WHERE inner_product(q.embedding,c.embedding) >= 0.5 ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 1 | Unsupported vector
            WHERE cosine(q.embedding,c.embedding) >= c.id ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 1 | numeric request
            WHERE cosine(q.embedding,c.embedding) >= 0.5 OR c.active ORDER BY cosine(q.embedding,c.embedding) DESC LIMIT 1 | Unsupported vector
            WHERE c.price - c.published < 10 ORDER BY ip(q.embedding,c.embedding) LIMIT 1 | Unsupported vector
            WHERE q.category = 'book' OR CHAR_LENGTH(c.title) = 5 ORDER BY ip(q.embedding,c.embedding) LIMIT 1 | Unsupported vector
            WHERE q.category IS NULL OR CHAR_LENGTH(c.title) = 5 ORDER BY ip(q.embedding,c.embedding) LIMIT 1 | Unsupported vector
            """)
    void rejectsInvalidVectorLookupsBeforeSearch(String clause, String message) throws Exception {
        String sql = "SELECT c.id FROM queries q JOIN candidates c ON TRUE " + clause;
        new SqlTestCase(sql).setExpectedRootCause(new IllegalArgumentException(message)).test(vectorSchema());
    }

    @Test
    void rejectsUnsupportedRankingAndPagination() throws Exception {
        var schema = vectorSchema();
        String from = "SELECT c.id FROM queries q JOIN candidates c ON TRUE ";
        String order = "ORDER BY ip(q.embedding,c.embedding)";
        ConnectorSqlMatrix.assertCannotPlan(schema, from + order + " * 2 DESC LIMIT 2");
        ConnectorSqlMatrix.assertCannotPlan(schema, from + "WHERE c.active ORDER BY c.published DESC LIMIT 2");
        assertTrue(execute(schema, from + order + " DESC LIMIT 0").isEmpty());
        new SqlTestCase(from + order + " DESC LIMIT 0,2")
                .setExpectedRootCause(new CalciteException("LIMIT start, count", null)).test(schema);
    }

    @Test
    void appliesGlobalLimitAfterOrdinaryKeyJoin() throws Exception {
        var schema = vectorSchema();
        String sql = """
                SELECT q.id, c.id AS item_id, ip(q.embedding,c.embedding) AS similarity
                FROM bounded_queries q JOIN candidates c ON q.low_id = c.id
                WHERE q.enabled ORDER BY similarity DESC LIMIT 1
                """;
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        assertTrue(plan.getPhysicalPlan().contains("SqlrecEnumerableKvJoin"), plan::getPhysicalPlan);
        var rows = execute(schema, plan);
        assertEquals(1, rows.size());
        var hit = rows.getFirst();
        assertEquals(1L, hit[0]);
        assertEquals(102L, hit[1]);
        assertEquals(.8d, (Double) hit[2], 1e-5);
    }

    @Test
    void distinguishesOrdinaryVectorScoringFromIndexLookup() throws Exception {
        var schema = vectorSchema();
        String sql = """
                SELECT c.id, cosine(ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT),
                    CAST(0 AS FLOAT), CAST(0 AS FLOAT)], c.embedding) AS similarity
                FROM candidates c ORDER BY similarity DESC LIMIT 2
                """;
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        assertFalse(plan.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"), plan::getPhysicalPlan);
        var hits = execute(schema, plan);
        assertEquals(List.of(101L, 102L), hits.stream().map(r -> r[0]).toList());
        assertEquals(1d, (Double) hits.get(0)[1], 1e-5);
        assertEquals(.8d, (Double) hits.get(1)[1], 1e-5);
    }

    @Test
    void rightSideScalarFilterChangesTheSelectedCandidates() throws Exception {
        List<Object[]> rows = lookup("queries", "c.id >= 102", ">=($3, 102)", 1);
        assertMatches(rows, Map.of(1L, List.of(102L), 2L, List.of(201L)));
        assertScores(rows, Map.of(1L, List.of(.8d), 2L, List.of(1d)));
    }

    @Test
    void unmatchedMiddleInputDoesNotDropLaterMatches() throws Exception {
        List<Object[]> rows = lookup("mixed_queries", CATEGORY_FILTER, CATEGORY_REX_FILTER, 1);
        assertMatches(rows, Map.of(1L, List.of(101L), 2L, List.of(201L)));
        assertScores(rows, Map.of(1L, List.of(1d), 2L, List.of(1d)));
    }

    @Test
    void emptyInputAndNoMatchingCandidatesProduceNoRows() throws Exception {
        assertTrue(lookup("empty_queries", "", null, 2).isEmpty());
        assertTrue(lookup("unmatched_queries", CATEGORY_FILTER, CATEGORY_REX_FILTER, 2).isEmpty());
    }

    @Test
    void reorderedProjectionKeepsVectorsTitlesIdsAndScoresTogether() throws Exception {
        List<Object[]> rows = vectorQuery("SELECT q.id, c.embedding, c.id, c.title, "
                + "ip(q.embedding, c.embedding) AS score, q.embedding "
                + "FROM queries q JOIN candidates c ON 1=1 "
                + "ORDER BY ip(q.embedding, c.embedding) DESC LIMIT 2", null, 2);
        List<Object[]> canonicalRows = new ArrayList<>();
        for (Object[] row : rows) {
            assertEquals(6, row.length);
            long queryId = ((Number) row[0]).longValue();
            Candidate candidate = CANDIDATES.get(((Number) row[2]).longValue());
            assertNotNull(candidate, "Unexpected candidate ID: " + row[2]);
            assertEquals(candidate.title(), row[3]);
            assertVectorEquals(candidate.embedding(), row[1]);
            assertVectorEquals(queryId == 1 ? X : Y, row[5]);
            canonicalRows.add(new Object[]{row[0], row[2], row[3], row[4]});
        }
        assertMatches(canonicalRows, Map.of(1L, List.of(101L, 102L), 2L, List.of(201L, 202L)));
        assertScores(canonicalRows, Map.of(1L, List.of(1d, .8d), 2L, List.of(1d, .8d)));
    }

    private static List<Object[]> lookup(String input, String filter, String pushedFilter, int topK) throws Exception {
        return vectorQuery("SELECT q.id, c.id, c.title, ip(q.embedding, c.embedding) AS score FROM "
                + input + " q JOIN candidates c ON 1=1 " + (filter.isEmpty() ? "" : "WHERE " + filter + " ")
                + "ORDER BY ip(q.embedding, c.embedding) DESC LIMIT " + topK, pushedFilter, topK);
    }

    private static List<Object[]> vectorQuery(String sql, String pushedFilter, int topK) throws Exception {
        CalciteSchema schema = vectorSchema();
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        List<String> lookups = plan.getPhysicalPlan().lines().map(String::strip)
                .filter(line -> line.startsWith("SqlrecEnumerableVectorLookupJoin(")).toList();
        String expected = "SqlrecEnumerableVectorLookupJoin("
                + (pushedFilter == null ? "" : "pushedFilter=[" + pushedFilter + "], ")
                + "leftEmbeddingIndex=[2], rightEmbeddingField=[embedding], topKPerLeftRow=[" + topK + "])";
        assertEquals(List.of(expected), lookups, plan::getPhysicalPlan);
        return execute(schema, plan);
    }

    private static List<Object[]> search(CalciteSchema schema, String sql) throws Exception {
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        assertTrue(plan.getPhysicalPlan().contains("SqlrecEnumerableVectorLookupJoin"), plan::getPhysicalPlan);
        return execute(schema, plan);
    }

    private static List<Object[]> execute(CalciteSchema schema, String sql) throws Exception {
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        return execute(schema, plan);
    }

    private static List<Object[]> execute(CalciteSchema schema, BindableInterface plan) {
        var context = new ExecuteContextImpl(schema);
        context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
        var rows = plan.bind(context);
        return rows == null ? List.of() : rows.toList();
    }

    private static void assertMatches(List<Object[]> rows, Map<Long, List<Long>> expected) {
        Map<Long, List<Long>> actual = new LinkedHashMap<>();
        for (Object[] row : rows) {
            assertEquals(4, row.length);
            long candidateId = ((Number) row[1]).longValue();
            assertTrue(CANDIDATES.containsKey(candidateId), "Unexpected candidate ID: " + candidateId);
            assertEquals(CANDIDATES.get(candidateId).title(), row[2]);
            actual.computeIfAbsent(((Number) row[0]).longValue(), ignored -> new ArrayList<>()).add(candidateId);
        }
        // Map equality ignores input traversal order but preserves rank and duplicate counts per query.
        assertEquals(expected, actual);
    }

    private static void assertScores(List<Object[]> rows, Map<Long, List<Double>> expected) {
        Map<Long, List<Double>> actual = new LinkedHashMap<>();
        for (Object[] row : rows) {
            double score = ((Number) row[3]).doubleValue();
            assertTrue(Double.isFinite(score), "Score must be finite");
            actual.computeIfAbsent(((Number) row[0]).longValue(), ignored -> new ArrayList<>()).add(score);
        }
        assertEquals(expected.keySet(), actual.keySet());
        for (var entry : expected.entrySet()) {
            List<Double> scores = actual.get(entry.getKey());
            assertEquals(entry.getValue().size(), scores.size());
            for (int i = 0; i < scores.size(); i++) {
                assertEquals(entry.getValue().get(i), scores.get(i), 1e-5,
                        "Score mismatch for query " + entry.getKey() + " at rank " + i);
            }
        }
    }

    private static void assertVectorEquals(List<Float> expected, Object value) {
        List<?> actual = assertInstanceOf(List.class, value);
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i).doubleValue(), ((Number) actual.get(i)).doubleValue(), 1e-6);
        }
    }

    private record Candidate(String title, String genre, String tag, List<Float> embedding,
                             boolean active, String lang, long published, long category, long price) {}

    private record VectorQuery(long id, String category, List<Float> embedding) {
        Object[] row() {
            return new Object[]{id, category, embedding};
        }
    }

    private static final class QueryTable extends SqlRecTable implements ScannableTable {
        private final Object[][] rows;

        private QueryTable(Object[]... rows) { this.rows = rows; }

        @Override public Enumerable<Object[]> scan(DataContext root) { return Linq4j.asEnumerable(rows); }

        @Override public RelDataType getRowType(RelDataTypeFactory types) {
            return types.builder().add("id", SqlTypeName.BIGINT).add("category", SqlTypeName.VARCHAR)
                    .add("embedding", types.createArrayType(types.createSqlType(SqlTypeName.FLOAT), -1)).build();
        }
    }

    @ParameterizedTest
    @EnumSource(KeyType.class)
    void comparesMilvusPredicatesAndJoinsWithInMemorySql(KeyType keyType) throws Exception {
        var config = matrixConfig(keyType);
        var client = connect();
        try {
            createMatrixCollection(client, config, keyType);
            var schema = ConnectorSqlMatrix.schema(new MilvusCalciteTable(config));
            ConnectorSqlMatrix.seed(schema, keyType, true);
            ConnectorSqlMatrix.assertFilters(schema, keyType, false,
                    ConnectorSqlMatrix.LENGTH_OR, ConnectorSqlMatrix.ESCAPED_LIKE);
            ConnectorSqlMatrix.assertJoins(schema, keyType, false);
        } finally {
            dropCollection(client, config.collection);
        }
    }

    @Test
    void excludesValuesOnNullableNonKeyFieldsBeforeTopK() throws Exception {
        var config = matrixConfig(KeyType.BIGINT);
        var client = connect();
        try {
            createMatrixCollection(client, config, KeyType.BIGINT);
            var schema = ConnectorSqlMatrix.schema(new MilvusCalciteTable(config));
            registerVectorFunctions(schema);
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES
                        (1, NULL, NULL, ARRAY[1, 0]),
                        (2, 'blocked', 10, ARRAY[0.96, 0.28]),
                        (3, 'blocked', 10, ARRAY[0.8, 0.6]),
                        (4, 'keep', 20, ARRAY[0.6, 0.8]),
                        (5, 'other', 30, ARRAY[0, 1])
                    """, 5L);

            var fields = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("embedding", "ARRAY<FLOAT>"),
                    new FieldSchema("excluded_score", "ARRAY<BIGINT>"),
                    new FieldSchema("excluded_label", "ARRAY<VARCHAR>"));
            var queries = new CacheTable("exclusion_queries", Linq4j.asEnumerable(new Object[][]{
                    {1L, List.of(1f, 0f), List.of(10L, 4_294_967_316L), List.of("blocked")},
                    {2L, List.of(1f, 0f), List.of(), List.of()},
                    {3L, List.of(1f, 0f), null, null}
            }), DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), fields).getFieldList());
            schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false).add("exclusion_queries", queries);

            for (String field : List.of("score", "label")) {
                String sql = """
                        SELECT q.id, i.id AS item_id
                        FROM exclusion_queries q JOIN matrix_items i ON TRUE
                        WHERE NOT array_contains(q.excluded_%1$s, i.%1$s)
                        ORDER BY ip(q.embedding, i.embedding) DESC LIMIT 2
                        """.formatted(field);
                awaitRowsVisible(schema, sql, rows(row(1L, 4L), row(1L, 5L), row(2L, 2L), row(2L, 3L)));
                // The nearest item (1) has no value and must not consume a slot.
                var allowed = search(schema, sql.replace("NOT array_contains", "array_contains"));
                assertEquals(List.of(List.of(1L, 2L), List.of(1L, 3L)),
                        allowed.stream().map(hit -> List.of(hit[0], hit[1])).toList());
            }
        } finally {
            dropCollection(client, config.collection);
        }
    }

    @ParameterizedTest
    @CsvSource({"inner_product, IP, 1, 4.0, 1.0", "cosine, COSINE, 1, 1.0, 0.4472135955", "l2, L2, 2, 4.0, 9.0"})
    void searchesMatchingVectorIndexAndReturnsItsScore(String function, IndexParam.MetricType metric,
            long expectedId, double expectedScore, double otherScore) throws Exception {
        var config = matrixConfig(KeyType.BIGINT);
        var client = connect();
        try {
            createMatrixCollection(client, config, KeyType.BIGINT, metric);
            var schema = ConnectorSqlMatrix.schema(new MilvusCalciteTable(config));
            registerVectorFunctions(schema);
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES
                        (1, 'same direction', 10, ARRAY[CAST(4 AS FLOAT), CAST(0 AS FLOAT)]),
                        (2, 'closer distance', 20, ARRAY[CAST(1 AS FLOAT), CAST(2 AS FLOAT)])
                    """, 2L);
            String sql = """
                    SELECT i.id, %s(q.embedding, i.embedding) AS similarity
                    FROM (SELECT ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT)] AS embedding) q
                    JOIN matrix_items i ON 1 = 1
                    WHERE i.id > 0
                    ORDER BY similarity %s LIMIT 1
                    """.formatted(function, metric == IndexParam.MetricType.L2 ? "ASC" : "DESC");
            awaitRowsVisible(schema, "SELECT id FROM matrix_items ORDER BY id", rows(row(1L), row(2L)));
            for (String query : List.of(sql, sql.replace(function + "(", "ip("))) {
                var hits = search(schema, query);
                assertEquals(1, hits.size());
                assertEquals(expectedId, hits.getFirst()[0]);
                assertEquals(expectedScore, (Double) hits.getFirst()[1], 1e-5);
            }

            // Same vector, different cutoffs. Include an exact equality, a NULL between
            // successful requests and a looser bound that keeps the second hit.
            boolean distance = metric == IndexParam.MetricType.L2;
            var inputs = rows(row(1L, List.of(1f, 0f), expectedScore), row(2L, List.of(1f, 0f), null),
                    row(3L, List.of(1f, 0f), distance ? 10d : 0d));
            var fields = List.of(new FieldSchema("rid", "BIGINT"), new FieldSchema("embedding", "ARRAY<FLOAT>"),
                    new FieldSchema("cutoff", "DOUBLE"));
            schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false).add("thresholds",
                    CacheTable.fromRows("thresholds", inputs,
                            DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), fields).getFieldList()));
            String bounded = """
                    SELECT q.rid, i.id, %1$s(q.embedding, i.embedding) AS similarity
                    FROM thresholds q JOIN matrix_items i ON TRUE
                    WHERE %1$s(q.embedding, i.embedding) %2$s q.cutoff
                      AND %1$s(q.embedding, i.embedding) %2$s %3$s
                    ORDER BY similarity %4$s LIMIT 2
                    """.formatted(function, distance ? "<=" : ">=", distance ? "9" : "0", distance ? "ASC" : "DESC");
            var hits = search(schema, bounded);
            assertEquals(List.of(1L, 3L, 3L), hits.stream().map(r -> r[0]).toList());
            assertEquals(List.of(expectedId, expectedId, 3L - expectedId), hits.stream().map(r -> r[1]).toList());
            assertEquals(expectedScore, (Double) hits.get(0)[2], 1e-5);
            assertEquals(expectedScore, (Double) hits.get(1)[2], 1e-5);
            assertEquals(otherScore, (Double) hits.get(2)[2], 1e-5);
            if (distance) {
                var ranged = search(schema, """
                        SELECT q.rid, i.id FROM thresholds q JOIN matrix_items i ON TRUE
                        WHERE i.id BETWEEN q.rid AND 2
                        ORDER BY l2(q.embedding, i.embedding) LIMIT 2
                        """);
                assertEquals(List.of(List.of(1L, 2L), List.of(1L, 1L), List.of(2L, 2L)),
                        ranged.stream().map(r -> List.of(r[0], r[1])).toList());
            }
        } finally {
            dropCollection(client, config.collection);
        }
    }

    @Test
    void checksMilvusWriteVisibilityAndCompletedBatchBeforeFailure() throws Exception {
        var config = matrixConfig(KeyType.BIGINT);
        config.batchSize = 1;
        var client = connect();
        try {
            createMatrixCollection(client, config, KeyType.BIGINT);
            var table = new MilvusCalciteTable(config);
            var schema = ConnectorSqlMatrix.schema(table);
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES (1, 'initial', 10, ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT)])
                    """, 1L);
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 1", "initial");
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES (1, 'upserted', 10, ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT)])
                    """, 1L);
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 1", "upserted");
            ConnectorSqlMatrix.check(schema, "UPDATE matrix_items SET label = 'updated' WHERE id = 1", 1L);
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 1", "updated");
            ConnectorSqlMatrix.check(schema, "DELETE FROM matrix_items WHERE id = 1", 1L);
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 1");

            var rows = (MilvusCalciteTable.MilvusCollection) table.getModifiableCollection();
            var failure = assertThrows(MilvusClientException.class, () -> rows.addAll(List.of(
                    new Object[]{10L, "first", 100, List.of(1d, 0d)},
                    new Object[]{20L, "invalid dimension", 200, List.of(1d)},
                    new Object[]{30L, "not applied", 300, List.of(0d, 1d)})));
            assertTrue(failure.getMessage().contains("Incorrect dimension for field 'embedding'"), failure::toString);
            assertEquals(Set.of(10L), table.getByPrimaryKeyImpl(Set.of(10L, 20L, 30L)).keySet());
            ConnectorSqlMatrix.check(schema, "SELECT id FROM matrix_items ORDER BY id", 10L);
        } finally {
            dropCollection(client, config.collection);
        }
    }

    static MilvusConfig matrixConfig(KeyType keyType) {
        var config = new MilvusConfig();
        config.url = MILVUS_URL;
        config.token = "root:Milvus";
        config.database = "default";
        config.collection = "sqlrec_matrix_" + UUID.randomUUID().toString().replace("-", "");
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = new ArrayList<>(ConnectorSqlMatrix.fields(keyType));
        config.fieldSchemas.add(new FieldSchema("embedding", "ARRAY<FLOAT>"));
        return config;
    }

    static void createMatrixCollection(MilvusClientV2 client, MilvusConfig config, KeyType keyType) {
        createMatrixCollection(client, config, keyType, IndexParam.MetricType.COSINE);
    }

    private static void createMatrixCollection(MilvusClientV2 client, MilvusConfig config, KeyType keyType,
            IndexParam.MetricType metric) {
        var key = CreateCollectionReq.FieldSchema.builder().name("id").isPrimaryKey(true).autoID(false);
        if (keyType == KeyType.BIGINT) {
            key.dataType(DataType.Int64);
        } else {
            key.dataType(DataType.VarChar).maxLength(32);
        }
        var fields = List.of(key.build(),
                CreateCollectionReq.FieldSchema.builder().name("label").dataType(DataType.VarChar)
                        .maxLength(64).isNullable(true).build(),
                CreateCollectionReq.FieldSchema.builder().name("score").dataType(DataType.Int32)
                        .isNullable(true).build(),
                CreateCollectionReq.FieldSchema.builder().name("embedding").dataType(DataType.FloatVector)
                        .dimension(2).build());
        client.createCollection(CreateCollectionReq.builder().databaseName(config.database)
                .collectionName(config.collection)
                .collectionSchema(CreateCollectionReq.CollectionSchema.builder().fieldSchemaList(fields).build())
                .consistencyLevel(ConsistencyLevel.STRONG)
                .indexParams(List.of(IndexParam.builder().fieldName("embedding").indexName("embedding")
                        .indexType(IndexParam.IndexType.FLAT).metricType(metric).build()))
                .build());
    }

    private static CalciteSchema movieSchema() throws Exception {
        if (movieSchema == null) {
            movieClient = connect();
            createMovieCollection(movieClient, MOVIE_COLLECTION);
            movieSchema = seedMovieSchema(MOVIE_COLLECTION);
        }
        return movieSchema;
    }

    @AfterAll
    static void dropMovieCollection() {
        dropCollection(movieClient, MOVIE_COLLECTION);
    }

    private static CalciteSchema seedMovieSchema(String collection) throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                Map<String, Table> tableMap = new HashMap<>();
                tableMap.put("t1", movieTable(collection));
                tableMap.put("t2", new MovieInputTable());
                return tableMap;
            }
        });

        registerVectorFunctions(schema);
        new SqlTestCase(insertSql(TEST_ID_BASE, "SqlRec Coverage Movie Alpha", "Action", "Drama"), null).test(schema);
        new SqlTestCase(insertSql(TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta", "Comedy"), null).test(schema);
        new SqlTestCase(insertSql(TEST_ID_BASE + 2, "SqlRec Coverage Film Gamma", "Thriller", "Action"), null).test(schema);
        new SqlTestCase(insertSql(TEST_ID_BASE + 3, "SqlRec Coverage Movie Deleted", "Sci-Fi"), null).test(schema);
        new SqlTestCase(insertSql(TEST_ID_BASE + 4, "SqlRec Coverage \"Quoted\"", "Drama"), null).test(schema);

        awaitRowsVisible(
                schema,
                "select id, title from t1 where id between " + TEST_ID_BASE + " and "
                        + (TEST_ID_BASE + 4) + " order by id",
                rows(
                        row(TEST_ID_BASE, "SqlRec Coverage Movie Alpha"),
                        row(TEST_ID_BASE + 1, "SqlRec Coverage Movie Beta"),
                        row(TEST_ID_BASE + 2, "SqlRec Coverage Film Gamma"),
                        row(TEST_ID_BASE + 3, "SqlRec Coverage Movie Deleted"),
                        row(TEST_ID_BASE + 4, "SqlRec Coverage \"Quoted\"")));
        return schema;
    }

    private static void createMovieCollection(MilvusClientV2 client, String collection) {
        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .fieldSchemaList(Arrays.asList(
                        CreateCollectionReq.FieldSchema.builder()
                                .name("id").dataType(DataType.Int64)
                                .isPrimaryKey(true).autoID(false).build(),
                        CreateCollectionReq.FieldSchema.builder()
                                .name("title").dataType(DataType.VarChar).maxLength(512).build(),
                        CreateCollectionReq.FieldSchema.builder()
                                .name("genres").dataType(DataType.Array).elementType(DataType.VarChar)
                                .maxCapacity(64).maxLength(256).build(),
                        CreateCollectionReq.FieldSchema.builder()
                                .name("embedding").dataType(DataType.FloatVector).dimension(64).build()))
                .build();
        IndexParam embeddingIndex = IndexParam.builder()
                .fieldName("embedding")
                .indexName("embedding")
                .indexType(IndexParam.IndexType.AUTOINDEX)
                .metricType(IndexParam.MetricType.COSINE)
                .build();
        client.createCollection(CreateCollectionReq.builder()
                .databaseName("default")
                .collectionName(collection)
                .collectionSchema(collectionSchema)
                .indexParams(Collections.singletonList(embeddingIndex))
                .build());
    }

    static void dropCollection(MilvusClientV2 client, String collection) {
        if (client == null) {
            return;
        }
        try {
            if (client.hasCollection(HasCollectionReq.builder().collectionName(collection).build())) {
                client.dropCollection(DropCollectionReq.builder()
                        .databaseName("default").collectionName(collection).build());
            }
        } finally {
            client.close();
        }
    }

    static MilvusClientV2 connect() {
        return new MilvusClientV2(ConnectConfig.builder().uri(MILVUS_URL)
                .token("root:Milvus").dbName("default").build());
    }

    private static void registerVectorFunctions(CalciteSchema schema) throws Exception {
        var database = schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false);
        for (String name : List.of("ip", "inner_product", "cosine", "l2")) {
            UdfManager.addFunction(database, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
        }
        UdfManager.addFunction(schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false), "array_contains",
                "com.sqlrec.udf.scalar.ArrayContainsFunction");
        UdfManager.addFunction(schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false), "array_contains_all",
                "com.sqlrec.udf.scalar.ArrayContainsAllFunction");
        UdfManager.addFunction(schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false), "array_contains_any",
                "com.sqlrec.udf.scalar.ArrayContainsAnyFunction");
    }

    private static Object[] row(Object... values) {
        return values;
    }

    private static List<Object[]> rows(Object[]... values) {
        return Arrays.asList(values);
    }

    private static String insertSql(long id, String title, String... genres) {
        StringJoiner genreValues = new StringJoiner(", ");
        for (String genre : genres) {
            genreValues.add(sqlString(genre));
        }
        return "insert into t1 (id, embedding, title, genres) values ("
                + id + ", " + embeddingSql() + ", " + sqlString(title)
                + ", ARRAY[" + genreValues + "])";
    }

    private static String embeddingSql() {
        StringJoiner values = new StringJoiner(", ", "ARRAY[", "]");
        for (int i = 1; i <= 64; i++) {
            values.add(i + ".0");
        }
        return values.toString();
    }

    private static String sqlString(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static void awaitRowsVisible(
            CalciteSchema schema, String sql, List<Object[]> expectedRows) throws Exception {
        long deadline = System.nanoTime() + VISIBILITY_TIMEOUT_MILLIS * 1_000_000L;
        AssertionError lastFailure = null;
        do {
            try {
                new SqlTestCase(sql, expectedRows)
                        .setDebugOutput(false)
                        .test(schema);
                return;
            } catch (AssertionError failure) {
                // Retry stale reads only. A failed SQL statement cannot establish visibility.
                if (failure.getCause() != null) {
                    throw failure;
                }
                lastFailure = failure;
            }
            Thread.sleep(VISIBILITY_POLL_INTERVAL_MILLIS);
        } while (System.nanoTime() < deadline);

        throw new AssertionError(
                "Milvus test rows were not visible within " + VISIBILITY_TIMEOUT_MILLIS + " ms",
                lastFailure);
    }

    private static final class MovieInputTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            List<Float> embedding1 = new ArrayList<>();
            List<Float> embedding2 = new ArrayList<>();
            List<Float> embedding3 = new ArrayList<>();
            for (int i = 1; i <= 64; i++) {
                embedding1.add((float) i);
                embedding2.add((float) i);
                embedding3.add((float) i);
            }
            return Linq4j.asEnumerable(new Object[][]{
                    {TEST_ID_BASE, "Action", Arrays.asList("Action", "Drama"), embedding1},
                    {TEST_ID_BASE + 1, "Comedy", Arrays.asList("Comedy"), embedding2},
                    {TEST_ID_BASE + 2, "Sci-Fi", Arrays.asList("Sci-Fi", "Thriller"), embedding3}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return typeFactory.builder()
                    .add("ID", SqlTypeName.BIGINT)
                    .add("title", SqlTypeName.VARCHAR)
                    .add("genres", typeFactory.createArrayType(typeFactory.createSqlType(SqlTypeName.VARCHAR), -1))
                    .add("embedding", typeFactory.createArrayType(typeFactory.createSqlType(SqlTypeName.FLOAT), -1))
                    .build();
        }
    }

    private static Table movieTable(String collection) {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        fieldSchemas.add(new FieldSchema("id", "BIGINT"));
        fieldSchemas.add(new FieldSchema("title", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("genres", "ARRAY<VARCHAR>"));
        fieldSchemas.add(new FieldSchema("embedding", "ARRAY<FLOAT>"));

        MilvusConfig milvusConfig = new MilvusConfig();
        milvusConfig.url = MILVUS_URL;
        milvusConfig.token = "root:Milvus";
        milvusConfig.database = "default";
        milvusConfig.collection = collection;
        milvusConfig.fieldSchemas = fieldSchemas;
        milvusConfig.primaryKey = "id";
        milvusConfig.primaryKeyIndex = 0;

        return new MilvusCalciteTable(milvusConfig);
    }
}
