package com.sqlrec.frontend.thrift;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.utils.JsonUtils;
import com.sqlrec.schema.CalciteSchemaFactory;
import org.apache.calcite.jdbc.CalciteSchema;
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
import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class JdbcResultTypesTest {
    @Test
    @Timeout(30)
    void hiveJdbcReadsTypedMetadataValuesAndJsonFallbacks() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        CalciteSchemaFactory.setGlobalSchema(schema);
        TCLIServiceImpl service = new TCLIServiceImpl();
        try (ServerSocket socket = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))) {
            TServerSocket transport = new TServerSocket(socket);
            TThreadPoolServer server = new TThreadPoolServer(new TThreadPoolServer.Args(transport)
                    .processor(new TCLIService.Processor<>(service)).protocolFactory(new TBinaryProtocol.Factory()));
            Thread serverThread = Thread.ofPlatform().daemon().name("sqlrec-jdbc-types").start(server::serve);
            try (var connection = new HiveDriver().connect(
                    "jdbc:hive2://127.0.0.1:" + socket.getLocalPort() + "/default;auth=noSasl", new Properties());
                 var statement = connection.createStatement();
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
            } finally {
                server.stop();
                transport.close();
                serverThread.join(5000);
            }
        } finally {
            service.stop();
            CalciteSchemaFactory.setGlobalSchema(null);
        }
    }
}
