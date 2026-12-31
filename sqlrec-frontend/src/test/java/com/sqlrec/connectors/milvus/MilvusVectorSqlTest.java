package com.sqlrec.connectors.milvus;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.connectors.milvus.calcite.MilvusCalciteTable;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.connectors.milvus.utils.MilvusClientPoolUtils;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.executor.SqlExecutor;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.udf.config.FunctionConfigs;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.response.SearchResp;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MilvusVectorSqlTest {
    private static final List<Float> EMBEDDING = List.of(1f, 0f);
    private static final String QUERY = """
            SELECT p.id AS user_id, i.id AS item_id
            FROM profiles p JOIN items i ON 1 = 1
            WHERE array_contains_any(i.tags, p.tags) %s i.id > 100
            ORDER BY ip(p.embedding, i.embedding) DESC
            LIMIT 2
            """;

    @Test
    void andFilterSkipsProfileWithNullTags() throws Exception {
        var client = mock(MilvusClientV2.class);
        var matchingItem = searchResult(101, "book");
        var unfilteredItem = searchResult(4, "toy");
        when(client.search(any(SearchReq.class))).thenAnswer(call -> {
            var request = call.getArgument(0, SearchReq.class);
            return request.getFilter() == null || request.getFilter().isBlank() ? unfilteredItem : matchingItem;
        });

        assertEquals(List.of(List.of(1, 101)), executeQuery(QUERY.formatted("AND"), client));

        var request = ArgumentCaptor.forClass(SearchReq.class);
        verify(client).search(request.capture());
        assertEquals("(ARRAY_CONTAINS_ANY(tags, [\"book\"]) and id > 100)", request.getValue().getFilter());
        assertEquals(2, request.getValue().getTopK());
    }

    @Test
    void orFilterStillAppliesIdConditionForProfileWithNullTags() throws Exception {
        var client = mock(MilvusClientV2.class);
        var book = searchResult(4, "book");
        var aboveMinimumId = searchResult(101, "toy");
        when(client.search(any(SearchReq.class))).thenAnswer(call ->
                "id > 100".equals(call.getArgument(0, SearchReq.class).getFilter()) ? aboveMinimumId : book);

        assertEquals(List.of(List.of(1, 4), List.of(2, 101)), executeQuery(QUERY.formatted("OR"), client));

        var requests = ArgumentCaptor.forClass(SearchReq.class);
        verify(client, times(2)).search(requests.capture());
        assertEquals(List.of("(ARRAY_CONTAINS_ANY(tags, [\"book\"]) or id > 100)", "id > 100"),
                requests.getAllValues().stream().map(SearchReq::getFilter).toList());
    }

    @ParameterizedTest
    @CsvSource({"ip,", "inner_product, IP", "cosine, COSINE", "l2, L2"})
    void sendsRequestedMetricWithTopKAndFilter(String function, IndexParam.MetricType metric) throws Exception {
        var client = mock(MilvusClientV2.class);
        var matchingItem = searchResult(101, "book");
        when(client.search(any(SearchReq.class))).thenReturn(matchingItem);

        String sql = QUERY.formatted("AND").replace("ip(", function + "(")
                .replace("DESC", metric == IndexParam.MetricType.L2 ? "ASC" : "DESC");
        assertEquals(List.of(List.of(1, 101)), executeQuery(sql, client));

        var request = ArgumentCaptor.forClass(SearchReq.class);
        verify(client).search(request.capture());
        assertEquals(metric, request.getValue().getMetricType());
        assertEquals(2, request.getValue().getTopK());
        assertEquals("(ARRAY_CONTAINS_ANY(tags, [\"book\"]) and id > 100)", request.getValue().getFilter());
    }

    @Test
    void sendsEachProfilesExcludedIdsWithTheVectorSearch() throws Exception {
        var client = mock(MilvusClientV2.class);
        var matchingItem = searchResult(103, "book");
        when(client.search(any(SearchReq.class))).thenReturn(matchingItem);

        String sql = """
                SELECT p.id AS user_id, i.id AS item_id
                FROM profiles p JOIN items i ON TRUE
                WHERE NOT array_contains(p.excluded_ids, i.id) AND i.id > 100
                ORDER BY ip(p.embedding, i.embedding) DESC LIMIT 2
                """;
        assertEquals(List.of(List.of(1, 103), List.of(2, 103)), executeQuery(sql, client));

        var requests = ArgumentCaptor.forClass(SearchReq.class);
        verify(client, times(2)).search(requests.capture());
        assertEquals(List.of("(id NOT IN [101] and id > 100)", "(id NOT IN [102] and id > 100)"),
                requests.getAllValues().stream().map(SearchReq::getFilter).toList());
        assertEquals(List.of(2, 2), requests.getAllValues().stream().map(SearchReq::getTopK).toList());
    }

    private static List<List<Object>> executeQuery(String sql, MilvusClientV2 client) throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        var columns = List.of(new FieldSchema("id", "INT"),
                new FieldSchema("tags", "ARRAY<STRING>"), new FieldSchema("embedding", "ARRAY<FLOAT>"));
        var profileColumns = List.of(columns.get(0), columns.get(1), columns.get(2),
                new FieldSchema("excluded_ids", "ARRAY<INT>"));
        var fields = DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), profileColumns).getFieldList();
        database.add("profiles", new CacheTable("profiles", Linq4j.asEnumerable(new Object[][]{
                {1, List.of("book"), EMBEDDING, List.of(101)},
                {2, null, EMBEDDING, List.of(102)}
        }), fields));

        var config = new MilvusConfig();
        config.database = Consts.DEFAULT_SCHEMA_NAME;
        config.collection = "items";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = columns;
        var items = new MilvusCalciteTable(config);
        items.setTableName("items");
        database.add("items", items);
        for (String name : List.of("array_contains", "array_contains_any", "ip", "inner_product", "cosine", "l2")) {
            UdfManager.addFunction(database, name, FunctionConfigs.DEFAULT_SCALAR_FUNCTION_CONFIGS.get(name));
        }

        try (var schemas = mockStatic(CalciteSchemaFactory.class);
             var metadata = mockStatic(MetadataAccessFactory.class);
             var pool = mockStatic(MilvusClientPoolUtils.class)) {
            schemas.when(CalciteSchemaFactory::createCalciteSchema).thenReturn(schema);
            metadata.when(MetadataAccessFactory::getInstance).thenReturn(mock(MetadataAccess.class));
            pool.when(() -> MilvusClientPoolUtils.withClient(any(), any()))
                    .thenAnswer(call -> call.<Function<MilvusClientV2, SearchResp>>getArgument(1).apply(client));
            return new SqlExecutor().executeSql(sql).scan(null).toList().stream()
                    .map(row -> List.of(row[0], row[1])).toList();
        }
    }

    private static SearchResp searchResult(int id, String tag) {
        var hit = mock(SearchResp.SearchResult.class);
        when(hit.getEntity()).thenReturn(Map.of("id", id, "tags", List.of(tag), "embedding", EMBEDDING));
        var response = mock(SearchResp.class);
        when(response.getSearchResults()).thenReturn(List.of(List.of(hit)));
        return response;
    }
}
