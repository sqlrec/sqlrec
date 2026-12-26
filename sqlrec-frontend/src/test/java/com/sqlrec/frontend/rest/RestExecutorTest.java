package com.sqlrec.frontend.rest;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.SqlApiCache;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.executor.SqlExecutor;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.ProxyAllBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.udf.table.CallSqlRecApiFunction;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.CharsetUtil;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RestExecutorTest {
    private static final String TYPED_JSON_ROW = """
            {
              "tiny_value": -128,
              "small_value": 32767,
              "int_value": -2147483648,
              "long_value": 9007199254740993,
              "float_value": 1.25,
              "double_value": -2.5,
              "amount": 12345678901234.1250,
              "active": false,
              "code": "AB",
              "label": "电影",
              "empty_text": "",
              "day_value": "2024-02-29",
              "time_value": "12:34:56.123",
              "midnight": "00:00:00",
              "days": ["1969-12-31", null],
              "times": {"last": "23:59:59.120"},
              "event_time": "2024-02-29 12:34:56.123",
              "zoned_time": "2024-02-29 04:34:56.123 UTC",
              "events": {"1970-01-01 00:00:00.0": ["1969-12-31 23:59:59.123 UTC", null]},
              "labels": ["电影", null],
              "matrix": [[7, 8], [], null],
              "buckets": {"hits": [3, null], "empty": []},
              "empty_map": {}
            }
            """;

    @Test
    void sqlApiReturnsTypedJsonAndOmitsNullColumns() {
        CacheTable result = typedResult();
        try (var executors = mockConstruction(SqlExecutor.class, (executor, construction) -> {
            when(executor.executeSql("SELECT * FROM typed_result")).thenReturn(result);
            ExecuteContext context = mock(ExecuteContext.class);
            when(context.getVariables()).thenReturn(Map.of());
            when(executor.getExecuteContext()).thenReturn(context);
        })) {
            String json = postJson("/sql/v1", "{\"sqls\":[\"SELECT * FROM typed_result\"]}", HttpResponseStatus.OK);
            var statements = JsonParser.parseString(json).getAsJsonObject().getAsJsonArray("data");
            assertEquals(1, statements.size());
            assertTypedJsonRow(statements.get(0).getAsJsonObject(), JsonParser.parseString(TYPED_JSON_ROW).getAsJsonObject());
        }
    }

    @Test
    void functionApiReturnsTypedJsonAndKeepsNullColumns() throws Exception {
        CacheTable result = typedResult();
        try (FunctionFixture fixture = new FunctionFixture()) {
            when(fixture.proxy.getReturnDataFields()).thenReturn(result.getDataFields());
            when(fixture.proxy.bind(any())).thenReturn(result.scan(null));

            String json = postFunctionApi("{}", HttpResponseStatus.OK);
            JsonObject expected = JsonParser.parseString(TYPED_JSON_ROW).getAsJsonObject();
            expected.add("missing", JsonNull.INSTANCE);
            assertTypedJsonRow(JsonParser.parseString(json).getAsJsonObject(), expected);
        }
    }

    private static void assertTypedJsonRow(JsonObject result, JsonObject expected) {
        var rows = result.getAsJsonArray("data");
        assertNotNull(rows, result::toString);
        assertEquals(1, rows.size());
        JsonObject row = rows.get(0).getAsJsonObject();
        assertEquals(expected, row);
        // JsonPrimitive equality can compare numbers as doubles and miss changes to these literals.
        assertEquals("9007199254740993", row.get("long_value").getAsString());
        assertEquals("12345678901234.1250", row.get("amount").getAsString());
    }

    private static CacheTable typedResult() {
        var fields = DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), List.of(
                new FieldSchema("tiny_value", "TINYINT"), new FieldSchema("small_value", "SMALLINT"),
                new FieldSchema("int_value", "INTEGER"), new FieldSchema("long_value", "BIGINT"),
                new FieldSchema("float_value", "FLOAT"), new FieldSchema("double_value", "DOUBLE"),
                new FieldSchema("amount", "DECIMAL(18,4)"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("code", "CHAR(2)"), new FieldSchema("label", "VARCHAR"),
                new FieldSchema("empty_text", "VARCHAR"), new FieldSchema("day_value", "DATE"),
                new FieldSchema("time_value", "TIME(3)"), new FieldSchema("midnight", "TIME"),
                new FieldSchema("days", "ARRAY<DATE>"), new FieldSchema("times", "MAP<VARCHAR, TIME(3)>"),
                new FieldSchema("event_time", "TIMESTAMP(3)"),
                new FieldSchema("zoned_time", "TIMESTAMP_LTZ(3)"),
                new FieldSchema("events", "MAP<TIMESTAMP(3), ARRAY<TIMESTAMP_LTZ(3)>>"),
                new FieldSchema("labels", "ARRAY<VARCHAR>"), new FieldSchema("matrix", "ARRAY<ARRAY<INTEGER>>"),
                new FieldSchema("buckets", "MAP<VARCHAR, ARRAY<BIGINT>>"),
                new FieldSchema("empty_map", "MAP<VARCHAR, INTEGER>"), new FieldSchema("missing", "VARCHAR")))
                .getFieldList();
        Object[] row = {
                (byte) -128, (short) 32767, Integer.MIN_VALUE, 9007199254740993L, 1.25d, -2.5d,
                new BigDecimal("12345678901234.1250"), false, "AB", "电影", "",
                Math.toIntExact(LocalDate.parse("2024-02-29").toEpochDay()), 45_296_123, 0,
                Arrays.asList(-1, null), Map.of("last", 86_399_120),
                Instant.parse("2024-02-29T12:34:56.123Z").toEpochMilli(),
                Instant.parse("2024-02-29T12:34:56.123+08:00").toEpochMilli(),
                Map.of(0L, Arrays.asList(-877L, null)),
                Arrays.asList("电影", null), Arrays.asList(List.of(7, 8), List.of(), null),
                Map.of("hits", Arrays.asList(3L, null), "empty", List.of()), Map.of(), null
        };
        return new CacheTable("typed_result", Linq4j.singletonEnumerable(row), fields);
    }

    @Test
    void functionApiPreservesAllNullColumnsForTheCallersLikeSchema() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            var fields = List.of(DataTypeUtils.getRelDataTypeField("score", 0, "DOUBLE"),
                    DataTypeUtils.getRelDataTypeField("id", 1, "BIGINT"));
            var attributes = DataTypeUtils.getRelDataTypeField("attributes", 2, "MAP<INT, STRING>");
            var nested = Collections.singletonMap(1, null);
            when(fixture.proxy.getReturnDataFields()).thenReturn(List.of(fields.get(0), fields.get(1), attributes));
            when(fixture.proxy.bind(any())).thenReturn(Linq4j.asEnumerable(
                    List.of(new Object[]{null, 1L, nested}, new Object[]{null, 2L, nested})));

            String json = postFunctionApi("{}", HttpResponseStatus.OK);
            Map<String, Object> body = JsonUtils.parseJsonToMap(json);
            assertFalse(body.containsKey("columns"));
            assertFalse(body.containsKey("msg"));
            var response = JsonUtils.fromJson(json, ExecuteData.class);
            assertEquals(2, response.getData().size());
            for (int i = 0; i < response.getData().size(); i++) {
                var row = response.getData().get(i);
                assertTrue(row.containsKey("score"));
                assertNull(row.get("score"));
                assertEquals(i + 1L, row.get("id"));
                assertEquals(Collections.singletonMap("1", null), row.get("attributes"));
            }

            var call = new CallSqlRecApiFunction((url, data, params) -> response);
            var input = new CacheTable("input", Linq4j.emptyEnumerable(), fields);
            var output = call.evaluate(new ExecuteContextImpl(fixture.schema), "http://unused.invalid", input);
            assertEquals(0, DataTypeUtils.findFieldIndex(output.getDataFields(), "score"));
            assertEquals(SqlTypeName.NULL, output.getDataFields().getFirst().getType().getSqlTypeName());

            var rows = RowTransformUtils.adaptRowsToSchema(output.scan(null), fields, output.getDataFields());
            assertArrayEquals(new Object[]{null, 1L}, rows.get(0));
            assertArrayEquals(new Object[]{null, 2L}, rows.get(1));

            var missing = List.of(DataTypeUtils.getRelDataTypeField("missing", 0, "DOUBLE"));
            assertTrue(assertThrows(RuntimeException.class, () -> RowTransformUtils.adaptRowsToSchema(
                    output.scan(null), missing, output.getDataFields())).getMessage().contains("desired field not found"));
        }
    }

    private static String postFunctionApi(String body, HttpResponseStatus expectedStatus) {
        return postJson("/api/v1/example", body, expectedStatus);
    }

    private static String postJson(String path, String body, HttpResponseStatus expectedStatus) {
        EmbeddedChannel channel = new EmbeddedChannel(new HttpServerHandler());
        try {
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, path,
                    Unpooled.copiedBuffer(body, CharsetUtil.UTF_8));
            request.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            assertNotNull(response);
            try {
                assertEquals(expectedStatus, response.status());
                assertEquals("application/json", response.headers().get(HttpHeaderNames.CONTENT_TYPE));
                return response.content().toString(CharsetUtil.UTF_8);
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void excludesFunctionResultParamsWithoutChangingExecutionVariables() throws Exception {
        boolean previous = SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.getDefaultValue();
        SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.setDefaultValue(false);
        try (FunctionFixture fixture = new FunctionFixture()) {
            when(fixture.proxy.bind(any())).thenAnswer(call -> {
                ExecuteContext context = call.getArgument(0);
                assertEquals("value", context.getVariable("key"));
                assertEquals("true", context.getVariable("EXECUTE_RESULT_INCLUDE_PARAMS"));
                return Linq4j.asEnumerable(Collections.singletonList(new Object[]{"done"}));
            });
            ExecuteData result = RestFunctionExecutor.execute("example",
                    "{\"params\":{\"key\":\"value\",\"EXECUTE_RESULT_INCLUDE_PARAMS\":\"true\"}}");
            assertEquals(List.of(Map.of("value", "done")), result.getData());
            assertNull(result.getParams());
            assertFalse(JsonUtils.parseJsonToMap(JsonUtils.toJson(result)).containsKey("params"));
        } finally {
            SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.setDefaultValue(previous);
        }
    }

    @Test
    void excludesSqlResultParamsWithoutChangingExecutionInputsOrRows() throws Exception {
        boolean previous = SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.getDefaultValue();
        SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.setDefaultValue(false);
        try (var executors = mockConstruction(SqlExecutor.class, (executor, construction) -> {
            when(executor.executeSql("ok")).thenReturn(new CacheTable("result",
                    Linq4j.asEnumerable(Collections.singletonList(new Object[]{"done"})),
                    DataTypeUtils.getStringTypeField("value")));
            ExecuteContext context = mock(ExecuteContext.class);
            when(context.getVariables()).thenReturn(Map.of("key", "value"));
            when(executor.getExecuteContext()).thenReturn(context);
        })) {
            ExecuteData result = RestSqlExecutor.execute(
                    "{\"sqls\":[\"ok\"],\"params\":{\"key\":\"value\"}}").getData().get(0);
            verify(executors.constructed().get(0)).setExecuteParams(Map.of("key", "value"));
            assertEquals(List.of(Map.of("value", "done")), result.getData());
            assertNull(result.getParams());
            assertFalse(JsonUtils.parseJsonToMap(JsonUtils.toJson(result)).containsKey("params"));
        } finally {
            SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.setDefaultValue(previous);
        }
    }

    @Test
    void keepsFunctionValidationOrderAndMessages() {
        assertEquals("API name is required", assertThrows(IllegalArgumentException.class,
                () -> RestFunctionExecutor.execute(" ", "{bad")).getMessage());
        for (String body : new String[]{null, "", " \t"}) {
            assertEquals("request body is required; expected a JSON object",
                    assertThrows(IllegalArgumentException.class,
                            () -> RestFunctionExecutor.execute("example", body)).getMessage());
        }
        assertEquals("request body must be a JSON object", assertThrows(IllegalArgumentException.class,
                () -> RestFunctionExecutor.execute("example", "null")).getMessage());
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> RestFunctionExecutor.execute("example", "{bad"));
        assertTrue(error.getMessage().startsWith("invalid JSON request body: "));
        assertInstanceOf(JsonParseException.class, error.getCause());
    }

    @Test
    void keepsSqlValidationMessages() {
        for (String body : new String[]{null, "", " \t"}) {
            assertEquals("request body is required; expected JSON with a non-empty sqls array",
                    assertThrows(IllegalArgumentException.class,
                            () -> RestSqlExecutor.execute(body)).getMessage());
        }
        assertEquals("request body must be a JSON object with a non-empty sqls array",
                assertThrows(IllegalArgumentException.class, () -> RestSqlExecutor.execute("null")).getMessage());
        for (String body : new String[]{"{}", "{\"sqls\":null}", "{\"sqls\":[]}"}) {
            assertEquals("sqls must be a non-empty array",
                    assertThrows(IllegalArgumentException.class, () -> RestSqlExecutor.execute(body)).getMessage());
        }
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> RestSqlExecutor.execute("{bad"));
        assertTrue(error.getMessage().startsWith("invalid JSON request body: "));
        assertInstanceOf(JsonParseException.class, error.getCause());
    }

    @Test
    void tagsSqlWithTheFirstWordAfterComments() throws Exception {
        String sql = "/* query */ -- note\nselect 1";
        var composite = MetricsUtils.getCompositeMeterRegistry();
        var registry = new SimpleMeterRegistry();
        composite.add(registry);
        try (var executors = mockConstruction(SqlExecutor.class, (executor, construction) -> {
            ExecuteContext context = mock(ExecuteContext.class);
            when(executor.getExecuteContext()).thenReturn(context);
            when(context.getVariables()).thenReturn(Map.of());
            when(executor.executeSql(sql)).thenReturn(new CacheTable("result",
                    Linq4j.emptyEnumerable(), DataTypeUtils.getStringTypeField("value")));
        })) {
            RestSqlExecutor.execute(JsonUtils.toJson(Map.of("sqls", List.of(sql))));

            verify(executors.constructed().getFirst()).executeSql(sql);
            assertEquals(1, registry.get(Consts.METRICS_SQL_EXECUTION_DURATION)
                    .tags("statement_type", "SELECT", "outcome", "success").timer().count());
        } finally {
            composite.remove(registry);
            registry.close();
        }
    }

    @Test
    void initializesInputTablesAndContextBeforeBindingAndCopiesParamsBeforeReadingRows() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            when(fixture.function.getInputTables()).thenReturn(
                    List.of(new InputTable("input", DataTypeUtils.getStringTypeField("value"))));
            AtomicReference<ExecuteContext> context = new AtomicReference<>();
            var rows = Linq4j.singletonEnumerable(new Object[]{"result"}).select(row -> {
                context.get().setVariable("value", "after");
                return row;
            });
            when(fixture.proxy.bind(argThat(execution -> execution.getSchema() == fixture.schema))).thenAnswer(call -> {
                ExecuteContext execution = call.getArgument(0);
                context.set(execution);
                assertEquals("before", execution.getVariable("value"));
                assertEquals("test", execution.getVariable("source"));
                assertArrayEquals(new Object[]{"input value"}, ((CacheTable) fixture.schema.plus()
                        .getTable("input")).scan(null).toList().get(0));
                return rows;
            });

            ExecuteData result = RestFunctionExecutor.execute(" Example ",
                    "{\"data\":{\"input\":[{\"value\":\"input value\"}]},"
                            + "\"params\":{\"value\":\"before\",\"source\":\"test\"}}");

            assertEquals(List.of(Map.of("value", "result")), result.getData());
            assertEquals("before", result.getParams().get("value"));
            assertEquals("after", context.get().getVariable("value"));
            assertFalse(context.get().isCancelled());
            assertNull(result.getMsg());
            fixture.apis.verify(() -> SqlApiCache.get("example"));
        }
    }

    @Test
    void returnsVariablesAndMessageWhenFunctionHasNoResult() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            ExecuteData result = RestFunctionExecutor.execute("EXAMPLE", "{\"params\":{\"key\":\"value\"}}");
            assertEquals("API 'example' returned no result", result.getMsg());
            assertEquals("value", result.getParams().get("key"));
            assertNull(result.getData());
        }
    }

    @Test
    @SilenceLoggers(RestFunctionExecutor.class)
    void executionFailureCancelsContextAndPreservesCause() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            AtomicReference<ExecuteContext> context = new AtomicReference<>();
            IllegalStateException failure = new IllegalStateException(" ");
            when(fixture.proxy.bind(any())).thenAnswer(call -> {
                context.set(call.getArgument(0));
                throw failure;
            });
            RuntimeException error = assertThrows(RuntimeException.class,
                    () -> RestFunctionExecutor.execute("EXAMPLE", "{}"));
            assertEquals("failed to execute API 'example': function execution failed", error.getMessage());
            assertSame(failure, error.getCause());
            assertTrue(context.get().isCancelled());
        }
    }

    @Test
    void inputValidationFailsBeforeContextCreationAndExecutionPreparation() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture();
             var contexts = mockConstruction(ExecuteContextImpl.class)) {
            when(fixture.function.getInputTables()).thenReturn(
                    List.of(new InputTable("input", DataTypeUtils.getStringTypeField("value"))));
            assertEquals("data is required for input table 'input'", assertThrows(IllegalArgumentException.class,
                    () -> RestFunctionExecutor.execute("example", "{}")).getMessage());
            assertEquals("input table 'input' is missing from data", assertThrows(IllegalArgumentException.class,
                    () -> RestFunctionExecutor.execute("example", "{\"data\":{}}")).getMessage());
            assertTrue(contexts.constructed().isEmpty());
            fixture.preparation.verifyNoInteractions();
        }
    }

    @Test
    void nullInputTableReturnsBadRequestAndEmptyArrayIsAccepted() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            when(fixture.function.getInputTables()).thenReturn(
                    List.of(new InputTable("input", DataTypeUtils.getStringTypeField("value"))));

            String error = postFunctionApi("{\"data\":{\"input\":null}}", HttpResponseStatus.BAD_REQUEST);
            assertEquals("input table 'input' must be an array", JsonUtils.fromJson(error, ExecuteData.class).getMsg());
            fixture.preparation.verifyNoInteractions();

            postFunctionApi("{\"data\":{\"input\":[]}}", HttpResponseStatus.OK);
            assertTrue(((CacheTable) fixture.schema.plus().getTable("input")).scan(null).toList().isEmpty());
        }
    }

    @Test
    void rejectsInvalidInputRowsBeforeExecutingTheFunction() throws Exception {
        try (FunctionFixture fixture = new FunctionFixture()) {
            var fields = List.of(DataTypeUtils.getRelDataTypeField("day_value", 0, "DATE"),
                    DataTypeUtils.getRelDataTypeField("tags", 1, "MAP<INT, STRING>"));
            when(fixture.function.getInputTables()).thenReturn(List.of(new InputTable("input", fields)));

            for (String row : List.of("null", "{\"day_value\":\"2025-02-29\"}",
                    "{\"tags\":1}", "{\"tags\":[]}", "{\"tags\":{\"01\":null,\"1\":\"b\"}}")) {
                postFunctionApi("{\"data\":{\"input\":[" + row + "]}}", HttpResponseStatus.BAD_REQUEST);
            }
            fixture.preparation.verifyNoInteractions();
        }
    }

    @Test
    void missingFunctionFailsBeforeSchemaCreation() throws Exception {
        try (var apis = mockStatic(SqlApiCache.class);
             var schemas = mockStatic(CalciteSchemaFactory.class);
             var factory = mockStatic(MetadataAccessFactory.class)) {
            var metadata = mock(MetadataAccess.class);
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            SqlApi api = mock(SqlApi.class);
            when(api.getFunctionName()).thenReturn("missing_api_function");
            apis.when(() -> SqlApiCache.get("example")).thenReturn(api);
            assertEquals("function 'missing_api_function' configured for API 'example' was not found",
                    assertThrows(IllegalStateException.class,
                            () -> RestFunctionExecutor.execute("EXAMPLE", "{}")).getMessage());
            verify(metadata).getSqlFunction("missing_api_function");
            schemas.verifyNoInteractions();
        }
    }

    @Test
    void sqlBatchReturnsCompletedResultsAndStopsAtFirstFailure() throws Exception {
        try (var executors = mockConstruction(SqlExecutor.class, (executor, context) -> {
            when(executor.executeSql("bad")).thenThrow(new IllegalArgumentException("bad SQL"));
            when(executor.executeSql("ok")).thenReturn(new CacheTable("result",
                    Linq4j.asEnumerable(Collections.singletonList(new Object[]{"done"})),
                    DataTypeUtils.getStringTypeField("value")));
            ExecuteContext execution = mock(ExecuteContext.class);
            when(execution.getVariables()).thenReturn(Map.of("key", "value"));
            when(executor.getExecuteContext()).thenReturn(execution);
        })) {
            List<ExecuteData> results = RestSqlExecutor.execute("""
                    {"sqls":["ok","bad","DELETE FROM items"],"params":{"key":"value"}}
                    """).getData();
            assertEquals(2, results.size());
            assertEquals(List.of(Map.of("value", "done")), results.get(0).getData());
            assertEquals(Map.of("key", "value"), results.get(0).getParams());
            assertEquals("sqls[1] failed: bad SQL", results.get(1).getMsg());
            SqlExecutor executor = executors.constructed().get(0);
            var order = inOrder(executor);
            order.verify(executor).setExecuteParams(Map.of("key", "value"));
            order.verify(executor).executeSql("ok");
            order.verify(executor).executeSql("bad");
            verify(executor, never()).executeSql("DELETE FROM items");
        }
    }

    @Test
    void sqlBatchStopsAtNullOrBlankStatement() throws Exception {
        ExecuteContext execution = mock(ExecuteContext.class);
        try (var executors = mockConstruction(SqlExecutor.class, (executor, context) ->
                when(executor.getExecuteContext()).thenReturn(execution))) {
            for (String body : List.of("{\"sqls\":[null,\"DELETE FROM items\"]}",
                    "{\"sqls\":[\" \",\"DELETE FROM items\"]}")) {
                List<ExecuteData> results = RestSqlExecutor.execute(body).getData();
                assertEquals(1, results.size());
                assertEquals("sqls[0] is null or empty; skipped execution", results.getFirst().getMsg());
                verify(executors.constructed().getLast(), never()).executeSql(any());
            }
        }
    }

    private static final class FunctionFixture implements AutoCloseable {
        private final SqlFunctionBindable function = mock(SqlFunctionBindable.class);
        private final BindableInterface proxy = mock(BindableInterface.class);
        private final CalciteSchema schema = CalciteSchema.createRootSchema(false);
        private final MockedStatic<SqlApiCache> apis = mockStatic(SqlApiCache.class);
        private final MockedStatic<CalciteSchemaFactory> schemas = mockStatic(CalciteSchemaFactory.class);
        private final MockedStatic<ProxyAllBindable> preparation = mockStatic(ProxyAllBindable.class);
        private final MockedConstruction<CompileManager> compilers;

        private FunctionFixture() throws Exception {
            SqlApi api = mock(SqlApi.class);
            when(api.getFunctionName()).thenReturn("function");
            apis.when(() -> SqlApiCache.get("example")).thenReturn(api);
            schemas.when(CalciteSchemaFactory::createCalciteSchema).thenReturn(schema);
            preparation.when(() -> ProxyAllBindable.wrap(function)).thenReturn(proxy);
            when(function.getInputTables()).thenReturn(List.of());
            when(proxy.getReturnDataFields()).thenReturn(DataTypeUtils.getStringTypeField("value"));
            compilers = mockConstruction(CompileManager.class, (compiler, context) ->
                    when(compiler.findSqlFunction("function")).thenReturn(function));
        }

        @Override
        public void close() {
            compilers.close();
            preparation.close();
            schemas.close();
            apis.close();
        }
    }
}
