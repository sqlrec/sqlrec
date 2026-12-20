package com.sqlrec.connectors.milvus.flink;

import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.connectors.milvus.handler.MilvusHandler;
import com.sqlrec.common.internal.utils.SilenceLoggers;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Arrays;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Mock unit tests for the Milvus Flink sink: verify buffering until batch-size,
 * flush on checkpoint / close, RowKind routing and error propagation.
 */
@ExtendWith(MockitoExtension.class)
class MilvusSinkFunctionTest {

    @Mock
    MilvusHandler mockHandler;

    private MilvusSinkFunction<RowData> sink;

    @BeforeEach
    void setUp() throws Exception {
        MilvusConfig config = new MilvusConfig();
        config.url = "http://localhost:19530";
        config.database = "db";
        config.collection = "t";
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = Arrays.asList(
                new FieldSchema("id", "string"),
                new FieldSchema("name", "string"));
        config.batchSize = 2;
        // 1 hour: keeps the interval-based flush out of these tests
        config.flushInterval = 3600L;

        ResolvedSchema schema = ResolvedSchema.of(
                Column.physical("id", DataTypes.STRING()),
                Column.physical("name", DataTypes.STRING()));

        sink = new MilvusSinkFunction<>(config, schema);
        sink.setMilvusHandlerForTest(mockHandler);
        sink.open(new Configuration());
    }

    @AfterEach
    void tearDown() throws Exception {
        // best effort cleanup: swallow failures from intentionally-broken sinks
        try {
            sink.close();
        } catch (Exception ignored) {
            // expected in failure-propagation tests
        }
    }

    private RowData row(RowKind kind, String id, String name) {
        GenericRowData rowData = new GenericRowData(kind, 2);
        rowData.setField(0, StringData.fromString(id));
        rowData.setField(1, StringData.fromString(name));
        return rowData;
    }

    @Test
    void testUpsertBufferFlushedOnBatchSize() throws Exception {
        sink.invoke(row(RowKind.INSERT, "k1", "v1"), null);
        // below batch size: nothing submitted yet
        verify(mockHandler, never()).addBatch(anyList());

        sink.invoke(row(RowKind.INSERT, "k2", "v2"), null);
        verify(mockHandler).addBatch(argThat(rows -> rows.size() == 2
                && "k1".equals(rows.get(0)[0]) && "k2".equals(rows.get(1)[0])));
    }

    @Test
    void testDeleteBufferFlushedOnBatchSize() throws Exception {
        sink.invoke(row(RowKind.DELETE, "k1", "v1"), null);
        sink.invoke(row(RowKind.DELETE, "k2", "v2"), null);
        sink.snapshotState(null);

        verify(mockHandler).removeBatch(argThat(rows -> rows.size() == 2));
        verify(mockHandler, never()).addBatch(anyList());
    }

    @Test
    void testUpdateAfterGoesToUpsertBuffer() throws Exception {
        sink.invoke(row(RowKind.UPDATE_AFTER, "k1", "v1"), null);
        sink.invoke(row(RowKind.UPDATE_AFTER, "k2", "v2"), null);
        sink.snapshotState(null);

        verify(mockHandler).addBatch(argThat(rows -> rows.size() == 2));
    }

    @Test
    void testUpdateBeforeIgnored() throws Exception {
        RowData ignored = mock(RowData.class);
        when(ignored.getRowKind()).thenReturn(RowKind.UPDATE_BEFORE);
        sink.invoke(ignored, null);
        sink.snapshotState(null);

        verify(ignored, never()).getArity();
        verify(mockHandler, never()).addBatch(anyList());
        verify(mockHandler, never()).removeBatch(anyList());
    }

    @Test
    void testCheckpointFlushesPartialBuffers() throws Exception {
        sink.invoke(row(RowKind.INSERT, "k1", "v1"), null);
        sink.invoke(row(RowKind.DELETE, "k2", "v2"), null);

        sink.snapshotState(null);
        verify(mockHandler).addBatch(argThat(rows -> rows.size() == 1));
        verify(mockHandler).removeBatch(argThat(rows -> rows.size() == 1));
    }

    @Test
    void testMixedOperationsKeepInputOrder() throws Exception {
        sink.invoke(row(RowKind.DELETE, "same-key", "old"), null);
        sink.invoke(row(RowKind.INSERT, "same-key", "new"), null);
        sink.snapshotState(null);

        org.mockito.InOrder order = inOrder(mockHandler);
        order.verify(mockHandler).removeBatch(argThat(rows -> rows.size() == 1));
        order.verify(mockHandler).addBatch(argThat(rows -> rows.size() == 1));
    }

    @Test
    void testCloseFlushesRemainingBuffer() throws Exception {
        sink.invoke(row(RowKind.INSERT, "k1", "v1"), null);

        sink.close();
        verify(mockHandler).addBatch(argThat(rows -> rows.size() == 1));
    }

    @Test
    @SilenceLoggers(MilvusSinkFunction.class)
    void testFlushFailurePropagatesImmediately() throws Exception {
        doThrow(new RuntimeException("milvus down")).when(mockHandler).addBatch(anyList());

        sink.invoke(row(RowKind.INSERT, "k1", "v1"), null);
        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> sink.invoke(row(RowKind.INSERT, "k2", "v2"), null));
        assertTrue(ex.getMessage().contains("milvus down"));
    }
}
