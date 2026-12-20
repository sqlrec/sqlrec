package com.sqlrec.flink;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.FunctionProxyBindable;
import com.sqlrec.sql.parser.SqlCallSqlFunction;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sun.net.httpserver.HttpServer;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class BatchCallServiceBatchingTest {
    @ParameterizedTest(name = "Named ROW input: {0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void returnedMapsPreserveFilteredInputsFullBatchAndTrailingRows(boolean useNamedRow) throws Exception {
        List<JsonArray> requests = new CopyOnWriteArrayList<>();
        HttpServer server = startPredictionServer(requests, request -> {
            JsonArray embeddings = new JsonArray();
            for (JsonElement input : request) {
                JsonArray embedding = new JsonArray();
                embedding.add(input.getAsJsonObject().get("movie_id").getAsDouble() * 0.1);
                embeddings.add(embedding);
            }
            JsonObject response = new JsonObject();
            response.add("item_tower_emb", embeddings);
            return response;
        });
        try {
            StreamTableEnvironment table = createTableEnv();
            int extraFieldCount = useNamedRow ? 0 : 124;
            String extraArguments = IntStream.range(0, extraFieldCount)
                    .mapToObj(index -> ", 'feature_" + index + "', m.movie_id + " + index)
                    .collect(Collectors.joining());
            String inputArguments = useNamedRow ? "m.features"
                    : "'movie_id', m.movie_id, 'title', m.title, 'genres', m.genres, "
                            + "'genre_count', CAST(CARDINALITY(m.genres) AS FLOAT)" + extraArguments;
            String sql = "SELECT r.long_map['movie_id'], r.string_map['title'], "
                    + "r.string_array_map['genres'], r.double_array_map['item_tower_emb'], "
                    + "r.double_map['genre_count'] FROM (SELECT movie_id, title, genres, "
                    + "CAST(ROW(movie_id, title, genres, CAST(CARDINALITY(genres) AS FLOAT)) "
                    + "AS ROW<movie_id BIGINT, title STRING, genres ARRAY<STRING>, genre_count FLOAT>) AS features "
                    + "FROM (VALUES "
                    + "(1,'A',ARRAY['a','b'],'2024-01-01'),"
                    + "(2,'excluded',ARRAY['x'],'2024-01-02'),"
                    + "(3,'C',ARRAY['c'],'2024-01-01'),"
                    + "(4,'D',ARRAY['d'],'2024-01-01')) "
                    + "AS source(movie_id,title,genres,dt) WHERE dt = '2024-01-01') AS m, "
                    + "LATERAL TABLE(batch_call_service('http://localhost:" + server.getAddress().getPort()
                    + "/predict', 2, " + inputArguments + ")) AS r";
            List<Row> rows = new ArrayList<>();
            try (CloseableIterator<Row> result = table.executeSql(sql).collect()) {
                result.forEachRemaining(rows::add);
            }
            rows.sort(java.util.Comparator.comparingLong(row -> (Long) row.getField(0)));
            assertEquals(3, rows.size());
            assertEquals(List.of(1L, 3L, 4L), rows.stream()
                    .map(row -> (Long) row.getField(0)).collect(java.util.stream.Collectors.toList()));
            for (int i = 0; i < rows.size(); i++) {
                Row row = rows.get(i);
                assertEquals(List.of("A", "C", "D").get(i), row.getField(1));
                assertArrayEquals(i == 0 ? new String[]{"a", "b"} : new String[]{i == 1 ? "c" : "d"},
                        (String[]) row.getField(2));
                assertArrayEquals(new Double[]{(Long) row.getField(0) * 0.1}, (Double[]) row.getField(3));
                assertEquals(i == 0 ? 2.0 : 1.0, row.getField(4));
            }
            assertEquals(List.of(2, 1), requests.stream().map(JsonArray::size)
                    .collect(java.util.stream.Collectors.toList()));
            assertEquals(List.of(1L, 3L, 4L), requests.stream()
                    .flatMap(request -> java.util.stream.StreamSupport.stream(request.spliterator(), false))
                    .map(input -> input.getAsJsonObject().get("movie_id").getAsLong())
                    .collect(java.util.stream.Collectors.toList()));
            for (JsonArray request : requests) {
                for (JsonElement input : request) {
                    JsonObject movie = input.getAsJsonObject();
                    assertEquals(movie.getAsJsonArray("genres").size(), movie.get("genre_count").getAsFloat());
                    assertEquals(4 + extraFieldCount, movie.size());
                    for (int i = 0; i < extraFieldCount; i++) {
                        assertEquals(movie.get("movie_id").getAsInt() + i, movie.get("feature_" + i).getAsInt());
                    }
                }
            }
        } finally { server.stop(0); }
    }

    @ParameterizedTest(name = "Inline ROW with explicit field names: {0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void serializesInlineRowsWithOriginalFieldNames(boolean useNamedRow) throws Exception {
        List<JsonArray> requests = new CopyOnWriteArrayList<>();
        HttpServer server = startPredictionServer(requests, request -> new JsonObject());
        try {
            String inputArguments = useNamedRow ? "CAST(ROW(m.id, m.label) AS ROW<`EXPR$0` INT, label STRING>)"
                    : "ROW(m.id, m.label)";
            String labelKey = useNamedRow ? "label" : "EXPR$1";
            String sql = "SELECT r.long_map['EXPR$0'], r.string_map['" + labelKey + "'] "
                    + "FROM (VALUES (1, CAST(NULL AS STRING)), (2, 'wide')) AS m(id, label), "
                    + "LATERAL TABLE(batch_call_service('http://localhost:" + server.getAddress().getPort()
                    + "/predict', 2, " + inputArguments + ")) AS r";
            List<Row> output = new ArrayList<>();
            try (CloseableIterator<Row> result = createTableEnv().executeSql(sql).collect()) {
                result.forEachRemaining(output::add);
            }

            assertEquals(List.of(Row.of(1L, null), Row.of(2L, "wide")), output);
            String expectedJson = "[{\"EXPR$0\":1,\"" + labelKey + "\":null},"
                    + "{\"EXPR$0\":2,\"" + labelKey + "\":\"wide\"}]";
            assertEquals(List.of(JsonParser.parseString(expectedJson)), requests);
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest(name = "Flink batch size {0}")
    @ValueSource(ints = {2, 3})
    @Timeout(60)
    void sqlRecAndFlinkPreservePredictionsForTheSameInputRows(int batchSize) throws Exception {
        List<Long> ids = List.of(11L, 13L, 17L);
        List<Row> expected = List.of(
                Row.of(11L, 1.375d, List.of(11.25d, -11.5d), "v1", null),
                Row.of(13L, null, Arrays.asList(13.25d, null), "v1", null),
                Row.of(17L, 2.125d, List.of(17.25d, -17.5d), "v1", null));
        List<JsonArray> requests = new CopyOnWriteArrayList<>();
        HttpServer server = startPredictionServer(requests, request -> {
            JsonArray scores = new JsonArray();
            JsonArray versions = new JsonArray();
            JsonArray embeddings = new JsonArray();
            for (long id : requestIds(request)) {
                scores.add(id == 13 ? null : id / 8d);
                versions.add("v1");
                JsonArray embedding = new JsonArray();
                embedding.add(id + .25d);
                embedding.add(id == 13 ? null : -id - .5d);
                embeddings.add(embedding);
            }
            JsonObject response = new JsonObject();
            response.add("score", scores);
            response.add("embedding", embeddings);
            response.add("model_version", versions);
            return response;
        });
        try {
            String serviceUrl = "http://localhost:" + server.getAddress().getPort() + "/predict";
            var sqlRec = sqlRecPredictions(serviceUrl, ids);
            assertEquals(expected, sqlRec, "SQLREC predictions by document ID");
            assertEquals(List.of(ids), requests.stream().map(BatchCallServiceBatchingTest::requestIds)
                    .collect(Collectors.toList()), "SQLREC request rows");
            requests.clear();

            var flink = flinkPredictions(serviceUrl, batchSize, ids);
            assertEquals(sqlRec, flink, "Flink predictions by document ID");
            var expectedBatches = batchSize == 2 ? List.of(ids.subList(0, 2), ids.subList(2, 3)) : List.of(ids);
            assertEquals(expectedBatches, requests.stream().map(BatchCallServiceBatchingTest::requestIds)
                    .collect(Collectors.toList()), "Flink request rows, including the trailing batch");
        } finally {
            server.stop(0);
        }
    }

    private static List<Row> sqlRecPredictions(String serviceUrl, List<Long> ids) throws Exception {
        var input = List.of(new FieldSchema("document_id", "BIGINT"));
        var output = List.of(new FieldSchema("score", "DOUBLE"), new FieldSchema("embedding", "ARRAY<DOUBLE>"),
                new FieldSchema("model_version", "VARCHAR"), new FieldSchema("omitted_score", "DOUBLE"));
        var model = new ModelConf();
        model.setInputFields(input);
        var service = new ServiceConf();
        service.setModelConfig(model);
        service.setUrl(serviceUrl);
        var controller = mock(ModelController.class);
        when(controller.getOutputFields(model)).thenReturn(output);

        var schema = CalciteSchema.createRootSchema(false);
        var inputFields = DataTypeUtils.addTypeFields(List.of(), input);
        var documents = ids.stream().map(id -> new Object[]{id}).collect(Collectors.toList());
        schema.add("documents", new CacheTable("documents", Linq4j.asEnumerable(documents), inputFields));
        schema.add("prediction_shape", new CacheTable("prediction_shape", Linq4j.emptyEnumerable(),
                DataTypeUtils.addTypeFields(inputFields, output)));
        var context = spy(new ExecuteContextImpl(schema));
        doReturn(service).when(context).getServiceConfig("document-model");
        doReturn(controller).when(context).getModelController(model);
        var call = (SqlCallSqlFunction) SqlRecSqlParser.parse(
                "CALL call_service('document-model', documents) LIKE prediction_shape");
        return FunctionProxyBindable.getFunctionBindable(call, schema, new CompileManager())
                .bind(context).toList().stream().map(Row::of).collect(Collectors.toList());
    }

    private static List<Row> flinkPredictions(String serviceUrl, int batchSize, List<Long> ids) throws Exception {
        String values = ids.stream().map(id -> "(" + id + ")").collect(Collectors.joining(", "));
        String sql = "SELECT r.long_map['document_id'], r.double_map['score'], r.double_array_map['embedding'], "
                + "r.string_map['model_version'], r.double_map['omitted_score'] "
                + "FROM (SELECT CAST(ROW(document_id) AS ROW<document_id BIGINT>) AS features "
                + "FROM (VALUES " + values + ") AS documents(document_id)) AS m, "
                + "LATERAL TABLE(batch_call_service('" + serviceUrl + "', " + batchSize + ", m.features)) AS r";
        List<Row> rows = new ArrayList<>();
        try (var result = createTableEnv().executeSql(sql).collect()) {
            result.forEachRemaining(row -> {
                var embedding = (Double[]) row.getField(2);
                rows.add(Row.of(row.getField(0), row.getField(1), embedding == null ? null : Arrays.asList(embedding),
                        row.getField(3), row.getField(4)));
            });
        }
        rows.sort(Comparator.comparingLong(row -> (Long) row.getField(0)));
        return rows;
    }

    private static List<Long> requestIds(JsonArray request) {
        List<Long> ids = new ArrayList<>();
        for (JsonElement input : request) {
            ids.add(input.getAsJsonObject().get("document_id").getAsLong());
        }
        return ids;
    }

    private static StreamTableEnvironment createTableEnv() {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var table = StreamTableEnvironment.create(env);
        table.executeSql("CREATE TEMPORARY FUNCTION batch_call_service AS 'com.sqlrec.udf.udtf.BatchCallServiceUDTF'");
        return table;
    }

    private static HttpServer startPredictionServer(List<JsonArray> requests, Function<JsonArray, JsonObject> predict)
            throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/predict", exchange -> {
            JsonArray request = JsonParser.parseString(new String(
                    exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonArray();
            requests.add(request);
            byte[] bytes = predict.apply(request).toString().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var stream = exchange.getResponseBody()) {
                stream.write(bytes);
            }
        });
        server.start();
        return server;
    }
}
