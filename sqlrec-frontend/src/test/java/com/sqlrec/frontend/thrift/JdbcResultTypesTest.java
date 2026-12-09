package com.sqlrec.frontend.thrift;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.JsonUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.SqlApiCache;
import com.sqlrec.compiler.SqlFunctionCache;
import com.sqlrec.connectors.jdbc.calcite.JdbcCalciteTable;
import com.sqlrec.connectors.jdbc.config.JdbcConfig;
import com.sqlrec.connectors.jdbc.utils.JdbcDataSourceUtils;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.frontend.rest.HttpServerHandler;
import com.sqlrec.schema.CalciteSchemaFactory;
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
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.hive.jdbc.HiveDriver;
import org.apache.hive.service.rpc.thrift.TCLIService;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mockStatic;

class JdbcResultTypesTest {
    @Test
    @Timeout(30)
    void hiveJdbcReadsTypedMetadataValuesAndJsonFallbacks() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        CalciteSchemaFactory.setGlobalSchema(schema);
        try {
            withHiveConnection(connection -> {
                try (var statement = connection.createStatement();
                     var rows = statement.executeQuery("""
                             SELECT CAST(9007199254740993 AS BIGINT) AS id, CAST(1234.1250 AS DECIMAL(12,4)) AS amount,
                                    DATE '2024-02-29' AS day_value, TIMESTAMP '2024-02-29 12:34:56.123' AS event_time,
                                    X'00FF' AS payload, ARRAY[7, CAST(NULL AS INT)] AS entries, MAP['count', 3] AS counts,
                                    CAST(NULL AS BIGINT) AS optional_id
                             """)) {
                    var metadata = rows.getMetaData();
                    assertEquals(8, metadata.getColumnCount());
                    assertEquals(Types.BIGINT, metadata.getColumnType(1));
                    assertEquals(Types.DECIMAL, metadata.getColumnType(2));
                    assertEquals(12, metadata.getPrecision(2));
                    assertEquals(4, metadata.getScale(2));
                    assertEquals(Types.DATE, metadata.getColumnType(3));
                    assertEquals(Types.TIMESTAMP, metadata.getColumnType(4));
                    for (int index : List.of(5, 6, 7)) {
                        assertEquals(Types.VARCHAR, metadata.getColumnType(index));
                    }
                    assertEquals(Types.BIGINT, metadata.getColumnType(8));

                    assertTrue(rows.next());
                    assertEquals(9007199254740993L, rows.getLong(1));
                    assertEquals(new BigDecimal("1234.1250"), rows.getBigDecimal(2));
                    assertEquals(Date.valueOf("2024-02-29"), rows.getDate(3));
                    assertEquals(Timestamp.valueOf("2024-02-29 12:34:56.123"), rows.getTimestamp(4));
                    assertEquals("[0,-1]", rows.getString(5));
                    assertEquals("[7,null]", rows.getString(6));
                    assertEquals(Map.of("count", 3L), JsonUtils.parseJsonToMap(rows.getString(7)));
                    assertEquals(0, rows.getLong(8));
                    assertTrue(rows.wasNull());
                    assertFalse(rows.next());
                }
            });
        } finally {
            CalciteSchemaFactory.setGlobalSchema(null);
        }
    }

    @Test
    @Timeout(30)
    void h2QueryPreservesTypesAndNullsAcrossRestAndHiveJdbc() throws Exception {
        var config = new JdbcConfig();
        config.url = "jdbc:h2:mem:result_protocol_matrix_" + UUID.randomUUID();
        config.tableName = "items";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("day_value", "DATE"),
                new FieldSchema("clock_value", "TIME(3)"), new FieldSchema("payload", "VARBINARY(8)"),
                new FieldSchema("note", "VARCHAR"));
        String sql = "SELECT id, day_value, clock_value, payload, note FROM items ORDER BY id DESC";
        try (var h2 = DriverManager.getConnection(config.url); var setup = h2.createStatement()) {
            setup.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, day_value DATE, clock_value TIME(3),"
                    + " payload VARBINARY(8), note VARCHAR)");
            setup.execute("""
                    INSERT INTO items VALUES
                        (9007199254740993, DATE '2024-02-29', TIME '12:34:56.123', X'00FF', '电影'),
                        (1, NULL, NULL, NULL, NULL)
                    """);
            var table = new JdbcCalciteTable(config);
            CalciteSchema schema = CalciteSchema.createRootSchema(false);
            schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
                @Override
                protected Map<String, Table> getTableMap() {
                    return Map.of("items", table);
                }
            });
            CalciteSchemaFactory.setGlobalSchema(schema);

            var sqlResponse = post("/sql/v1", JsonUtils.toJson(Map.of("sqls", List.of(sql))));
            var statements = sqlResponse.getAsJsonArray("data");
            assertEquals(1, statements.size());
            assertRestRows(statements.get(0).getAsJsonObject(), false);

            String function = "result_format_matrix";
            new CompileManager().compileSqlFunction(function,
                    List.of("CREATE SQL FUNCTION " + function, "RETURN " + sql));
            try (var apis = mockStatic(SqlApiCache.class)) {
                apis.when(() -> SqlApiCache.get(function)).thenReturn(SqlApi.create(function, function));
                assertRestRows(post("/api/v1/" + function, "{}"), true);
            }

            withHiveConnection(connection -> {
                try (var statement = connection.createStatement(); var rows = statement.executeQuery(sql)) {
                    var metadata = rows.getMetaData();
                    assertEquals(5, metadata.getColumnCount());
                    assertEquals(Types.BIGINT, metadata.getColumnType(1));
                    assertEquals(Types.DATE, metadata.getColumnType(2));
                    assertEquals(Types.VARCHAR, metadata.getColumnType(3));
                    assertEquals(Types.VARCHAR, metadata.getColumnType(4));
                    assertEquals(Types.VARCHAR, metadata.getColumnType(5));
                    assertTrue(rows.next());
                    assertEquals(9007199254740993L, rows.getLong("id"));
                    assertEquals(Date.valueOf("2024-02-29"), rows.getDate("day_value"));
                    assertEquals("45296123", rows.getString("clock_value"));
                    assertEquals("[0,-1]", rows.getString("payload"));
                    assertEquals("电影", rows.getString("note"));
                    assertTrue(rows.next());
                    assertEquals(1L, rows.getLong("id"));
                    for (int index = 2; index <= 5; index++) {
                        assertNull(rows.getObject(index), metadata.getColumnName(index));
                        assertTrue(rows.wasNull());
                    }
                    assertFalse(rows.next());
                }
            });
        } finally {
            SqlFunctionCache.invalidateAll();
            CalciteSchemaFactory.setGlobalSchema(null);
            JdbcDataSourceUtils.closeAll();
        }
    }

    private static void assertRestRows(JsonObject response, boolean keepsNulls) {
        var rows = response.getAsJsonArray("data");
        assertNotNull(rows, response::toString);
        assertEquals(2, rows.size());
        var first = rows.get(0).getAsJsonObject();
        assertEquals(JsonParser.parseString("""
                {"id":9007199254740993,"day_value":"2024-02-29","clock_value":"12:34:56.123",
                 "payload":[0,-1],"note":"电影"}
                """), first);
        assertEquals("9007199254740993", first.get("id").getAsString());
        assertEquals(JsonParser.parseString(keepsNulls
                ? "{\"id\":1,\"day_value\":null,\"clock_value\":null,\"payload\":null,\"note\":null}"
                : "{\"id\":1}"), rows.get(1));
    }

    private static JsonObject post(String path, String body) {
        var channel = new EmbeddedChannel(new HttpServerHandler());
        try {
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, path,
                    Unpooled.copiedBuffer(body, CharsetUtil.UTF_8));
            request.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            assertNotNull(response);
            try {
                var json = response.content().toString(CharsetUtil.UTF_8);
                assertEquals(HttpResponseStatus.OK, response.status(), json);
                return JsonParser.parseString(json).getAsJsonObject();
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static void withHiveConnection(JdbcCheck check) throws Exception {
        TCLIServiceImpl service = new TCLIServiceImpl();
        try (ServerSocket socket = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))) {
            TServerSocket transport = new TServerSocket(socket);
            TThreadPoolServer server = new TThreadPoolServer(new TThreadPoolServer.Args(transport)
                    .processor(new TCLIService.Processor<>(service)).protocolFactory(new TBinaryProtocol.Factory()));
            Thread serverThread = Thread.ofPlatform().daemon().name("sqlrec-jdbc-types").start(server::serve);
            try (var connection = new HiveDriver().connect(
                    "jdbc:hive2://127.0.0.1:" + socket.getLocalPort() + "/default;auth=noSasl", new Properties())) {
                check.run(connection);
            } finally {
                server.stop();
                transport.close();
                serverThread.join(5000);
            }
        } finally {
            service.stop();
        }
    }

    @FunctionalInterface
    private interface JdbcCheck {
        void run(Connection connection) throws Exception;
    }
}
