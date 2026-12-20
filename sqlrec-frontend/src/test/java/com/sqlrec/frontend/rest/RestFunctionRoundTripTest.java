package com.sqlrec.frontend.rest;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.SqlApiCache;
import com.sqlrec.compiler.SqlFunctionCache;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.utils.SqlTestCase;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

class RestFunctionRoundTripTest {
    private static final String API = "matrix_echo_api";
    private static final String FUNCTION = "matrix_echo_function";
    private static final String TEMPORAL_API = "temporal_echo_api";
    private static final List<RelDataTypeField> TEMPORAL_FIELDS = List.of(
            DataTypeUtils.getRelDataTypeField("day_value", 0, "DATE"),
            DataTypeUtils.getRelDataTypeField("clock_value", 1, "TIME(3)"),
            DataTypeUtils.getRelDataTypeField("event_time", 2, "TIMESTAMP(3)"),
            DataTypeUtils.getRelDataTypeField("zoned_times", 3, "ARRAY<TIMESTAMP_LTZ(3)>"));
    private static final long LARGE_ID = 9_007_199_254_740_993L;
    private static final String NESTED_ARRAY = "ARRAY<ARRAY<BIGINT>>";
    private static NioEventLoopGroup eventLoop;
    private static Channel server;

    @BeforeAll
    static void startRemoteApi() throws Exception {
        var root = CalciteSchema.createRootSchema(false);
        root.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        CalciteSchemaFactory.setGlobalSchema(root);
        new CompileManager().compileSqlFunction(FUNCTION, List.of(
                "CREATE SQL FUNCTION " + FUNCTION,
                "DEFINE INPUT TABLE request_rows(id BIGINT, matrix ARRAY<ARRAY<BIGINT>>, note VARCHAR)",
                "RETURN request_rows"));
        new CompileManager().compileSqlFunction(TEMPORAL_API, List.of(
                "CREATE SQL FUNCTION " + TEMPORAL_API,
                """
                DEFINE INPUT TABLE request_rows(day_value DATE, clock_value TIME(3), event_time TIMESTAMP(3),
                                                zoned_times ARRAY<TIMESTAMP(3) WITH LOCAL TIME ZONE>)
                """,
                "RETURN request_rows"));
        // Seed API metadata before the HTTP event loop starts. Requests use the normal cache and executor.
        try (var factory = mockStatic(MetadataAccessFactory.class)) {
            var metadata = mock(MetadataAccess.class);
            when(metadata.getSqlApi(API)).thenReturn(SqlApi.create(API, FUNCTION));
            when(metadata.getSqlApi(TEMPORAL_API)).thenReturn(SqlApi.create(TEMPORAL_API, TEMPORAL_API));
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            SqlApiCache.get(API);
            SqlApiCache.get(TEMPORAL_API);
        }

        eventLoop = new NioEventLoopGroup(1);
        server = new ServerBootstrap().group(eventLoop).channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline().addLast(new HttpServerCodec(), new HttpObjectAggregator(64 * 1024),
                                new HttpServerHandler());
                    }
                }).bind("127.0.0.1", 0).sync().channel();
    }

    @AfterAll
    static void stopRemoteApi() {
        try {
            if (server != null) {
                server.close().syncUninterruptibly();
            }
        } finally {
            if (eventLoop != null) {
                eventLoop.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
            }
            SqlApiCache.invalidate(API);
            SqlApiCache.invalidate(TEMPORAL_API);
            SqlFunctionCache.invalidateAll();
            CalciteSchemaFactory.setGlobalSchema(null);
        }
    }

    @Test
    @Timeout(15)
    void remoteFunctionPreservesTemporalValuesInTheDeclaredLikeSchema() throws Exception {
        var caller = CalciteSchemaFactory.createCalciteSchema();
        var context = new ExecuteContextImpl(caller);
        Object[] input = {-1, 86_399_123, -877L, Arrays.asList(-877L, null, 0L)};
        Object[] nulls = {null, null, null, null};
        caller.add("request_rows", new CacheTable("request_rows",
                Linq4j.asEnumerable(List.of(input, nulls)), TEMPORAL_FIELDS));
        int port = ((InetSocketAddress) server.localAddress()).getPort();
        String sql = """
                CACHE TABLE received AS
                CALL CALL_SQLREC_API('http://127.0.0.1:%d/api/v1/%s', request_rows) LIKE request_rows
                """.formatted(port, TEMPORAL_API);
        new SqlTestCase(sql, List.<Object[]>of(new Object[]{"received", 2L}))
                .setDebugOutput(false).test(caller, context);

        var received = (CacheTable) caller.getTable("received", false).getTable();
        assertEquals(TEMPORAL_FIELDS, received.getDataFields());
        var rows = received.scan(null).toList();
        assertArrayEquals(input, rows.getFirst());
        assertArrayEquals(nulls, rows.getLast());
    }

    @ParameterizedTest(name = "{0} with LIKE {1}")
    @MethodSource("roundTripCases")
    @Timeout(15)
    void remoteFunctionReturnsRowsInTheDeclaredLikeSchema(InputShape input, String matrixType) throws Exception {
        var caller = CalciteSchemaFactory.createCalciteSchema();
        var context = new ExecuteContextImpl(caller);
        List<Object[]> requestRows = input == InputShape.ZERO_ROWS
                ? List.of() : List.<Object[]>of(new Object[]{LARGE_ID, input.matrix, null});
        caller.add("request_rows", new CacheTable("request_rows", Linq4j.asEnumerable(requestRows),
                fields(NESTED_ARRAY)));
        var templateFields = fields(matrixType);
        caller.add("return_template", new CacheTable("return_template", Linq4j.emptyEnumerable(), templateFields));
        int port = ((InetSocketAddress) server.localAddress()).getPort();
        String sql = """
                CACHE TABLE received AS
                CALL CALL_SQLREC_API('http://127.0.0.1:%d/api/v1/%s', request_rows) LIKE return_template
                """.formatted(port, API);
        new SqlTestCase(sql, List.<Object[]>of(new Object[]{"received", (long) requestRows.size()}))
                .setDebugOutput(false).test(caller, context);

        var entry = caller.getTable("received", false);
        assertNotNull(entry);
        var received = (CacheTable) entry.getTable();
        assertEquals(templateFields, received.getDataFields());
        var rows = received.scan(null).toList();
        assertEquals(requestRows.size(), rows.size());
        if (!requestRows.isEmpty()) {
            Object matrix = "VARCHAR".equals(matrixType) ? input.json : input.matrix;
            assertArrayEquals(new Object[]{LARGE_ID, matrix, null}, rows.getFirst());
        }
    }

    private static Stream<Arguments> roundTripCases() {
        return Arrays.stream(InputShape.values()).flatMap(shape -> Stream.of(NESTED_ARRAY, "VARCHAR")
                .map(matrixType -> Arguments.of(shape, matrixType)));
    }

    private static List<RelDataTypeField> fields(String matrixType) {
        return List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"),
                DataTypeUtils.getRelDataTypeField("matrix", 1, matrixType),
                DataTypeUtils.getRelDataTypeField("note", 2, "VARCHAR"));
    }

    private enum InputShape {
        POPULATED(List.of(Arrays.asList(LARGE_ID, null), List.of()), "[[9007199254740993,null],[]]"),
        EMPTY_ARRAY(List.of(), "[]"),
        NULL_ARRAY(null, null),
        ZERO_ROWS(null, null);

        private final List<List<Long>> matrix;
        private final String json;

        InputShape(List<List<Long>> matrix, String json) {
            this.matrix = matrix;
            this.json = json;
        }
    }
}
