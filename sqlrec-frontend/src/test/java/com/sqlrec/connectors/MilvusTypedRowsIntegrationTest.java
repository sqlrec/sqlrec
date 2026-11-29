package com.sqlrec.connectors;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.connectors.milvus.calcite.MilvusCalciteTable;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.utils.SqlTestCase;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.HasCollectionReq;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.UUID;

@Tag("integration")
@Timeout(60)
class MilvusTypedRowsIntegrationTest {
    @Test
    void stringKeysAndTypedRowsSurviveInsertScanUpdateAndDelete() throws Exception {
        MilvusConfig config = new MilvusConfig();
        config.url = "http://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30022";
        config.token = "root:Milvus";
        config.database = "default";
        config.collection = "sqlrec_typed_" + UUID.randomUUID().toString().replace("-", "");
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "VARCHAR"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("rating", "DOUBLE"), new FieldSchema("counts", "ARRAY<BIGINT>"),
                new FieldSchema("note", "VARCHAR"), new FieldSchema("embedding", "ARRAY<FLOAT>"));

        var client = new MilvusClientV2(ConnectConfig.builder()
                .uri(config.url).token(config.token).dbName(config.database).build());
        try {
            createCollection(client, config);
            assertTypedRows(config);
        } finally {
            try {
                if (client.hasCollection(HasCollectionReq.builder().collectionName(config.collection).build())) {
                    client.dropCollection(DropCollectionReq.builder()
                            .databaseName(config.database).collectionName(config.collection).build());
                }
            } finally {
                client.close();
            }
        }
    }

    private static void createCollection(MilvusClientV2 client, MilvusConfig config) {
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
}
