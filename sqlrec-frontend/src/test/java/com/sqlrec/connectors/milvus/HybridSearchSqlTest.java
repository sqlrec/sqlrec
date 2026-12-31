package com.sqlrec.connectors.milvus;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.ConnectorSqlMatrix.KeyType;
import com.sqlrec.connectors.milvus.calcite.MilvusCalciteTable;
import com.sqlrec.connectors.opensearch.OpenSearchTestIndex;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
@Timeout(60)
class HybridSearchSqlTest {
    @Test
    void mergesCachedMilvusAndOpenSearchHitsPerRequest() throws Exception {
        var config = MilvusSqlTest.matrixConfig(KeyType.BIGINT);
        var client = MilvusSqlTest.connect();
        try (var index = new OpenSearchTestIndex()) {
            MilvusSqlTest.createMatrixCollection(client, config, KeyType.BIGINT);
            var schema = ConnectorSqlMatrix.schema(new MilvusCalciteTable(config));
            var db = schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false);
            db.add("docs", index.create());
            for (String name : List.of("cosine", "text_score", "text_match")) {
                UdfManager.addFunction(db, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
            }
            var fields = List.of(new FieldSchema("rid", "INT"), new FieldSchema("words", "STRING"),
                    new FieldSchema("embedding", "ARRAY<FLOAT>"));
            db.add("requests", CacheTable.fromRows("requests", List.of(
                    new Object[]{1, "fox", List.of(1f, 0f)}, new Object[]{2, "blue", List.of(0f, 1f)}),
                    DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), fields).getFieldList()));
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES
                      (101, 'a', 1, ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT)]),
                      (102, 'b', 2, ARRAY[CAST(0.8 AS FLOAT), CAST(0.6 AS FLOAT)]),
                      (108, 'c', 3, ARRAY[CAST(0 AS FLOAT), CAST(1 AS FLOAT)]),
                      (110, 'd', 4, ARRAY[CAST(0.6 AS FLOAT), CAST(0.8 AS FLOAT)])
                    """, 4L);

            var vectors = execute(schema, """
                    CACHE TABLE vector_recall AS
                    SELECT q.rid, i.id, cosine(q.embedding,i.embedding) AS vector_score
                    FROM requests q JOIN matrix_items i ON TRUE
                    ORDER BY vector_score DESC LIMIT 2
                    """, "SqlrecEnumerableVectorLookupJoin");
            assertArrayEquals(new Object[]{"vector_recall", 4L}, vectors.getFirst());
            var documents = execute(schema, """
                    CACHE TABLE text_recall AS
                    SELECT q.rid, d.id, text_score(q.words,d.title) AS relevance
                    FROM requests q JOIN docs d ON TRUE
                    WHERE text_match(q.words,d.title)
                    ORDER BY d.id LIMIT 2
                    """, "SqlrecEnumerableTextLookupJoin");
            assertArrayEquals(new Object[]{"text_recall", 3L}, documents.getFirst());

            // 101 occurs in both channels. 102 occurs in a different channel for each request.
            var hits = execute(schema, """
                    SELECT rid, id, MAX(vector_score) AS similarity, MAX(relevance) AS relevance
                    FROM (
                        SELECT rid, id, vector_score, CAST(NULL AS DOUBLE) AS relevance FROM vector_recall
                        UNION ALL
                        SELECT rid, id, CAST(NULL AS DOUBLE) AS vector_score, relevance FROM text_recall
                    ) u
                    GROUP BY rid, id
                    ORDER BY rid, similarity DESC NULLS LAST, id
                    """, null);
            assertEquals(6, hits.size());
            assertHit(hits.get(0), 1, 101L, 1d, true);
            assertHit(hits.get(1), 1, 102L, .8d, false);
            assertHit(hits.get(2), 1, 103L, null, true);
            assertHit(hits.get(3), 2, 108L, 1d, false);
            assertHit(hits.get(4), 2, 110L, .8d, false);
            assertHit(hits.get(5), 2, 102L, null, true);
        } finally {
            MilvusSqlTest.dropCollection(client, config.collection);
        }
    }

    private static void assertHit(Object[] hit, int requestId, long id, Double similarity, boolean textMatch) {
        assertEquals(requestId, hit[0]);
        assertEquals(id, hit[1]);
        if (similarity == null) assertNull(hit[2]);
        else assertEquals(similarity, (Double) hit[2], 1e-5);
        if (textMatch) assertTrue((Double) hit[3] > 0);
        else assertNull(hit[3]);
    }

    private static List<Object[]> execute(CalciteSchema schema, String sql, String lookup) throws Exception {
        var plan = new CompileManager().compileSql(SqlRecSqlParser.parse(sql), schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        if (lookup != null) assertTrue(plan.getPhysicalPlan().contains(lookup), plan::getPhysicalPlan);
        var context = new ExecuteContextImpl(schema);
        context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
        return plan.bind(context).toList();
    }
}
