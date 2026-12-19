package com.sqlrec.connectors.milvus.flink;

import com.sqlrec.connectors.milvus.utils.MilvusClientPoolUtils;
import io.milvus.pool.MilvusClientV2Pool;
import io.milvus.v2.client.MilvusClientV2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.sink.SinkFunctionProvider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MilvusDynamicTableFactoryTest {
    @Test
    @SuppressWarnings("unchecked")
    void sinkUsesPhysicalFieldsAndKeyAfterComputedColumn() throws Exception {
        var schema = new ResolvedSchema(List.of(
                Column.computed("flag", new ValueLiteralExpression(1L)),
                Column.physical("id", DataTypes.BIGINT().notNull()),
                Column.physical("qty", DataTypes.BIGINT())),
                List.of(), UniqueConstraint.primaryKey("pk", List.of("id")));
        var table = mock(ResolvedCatalogTable.class);
        when(table.getResolvedSchema()).thenReturn(schema);
        when(table.getOptions()).thenReturn(Map.of("connector", "milvus", "url", "http://localhost:19530",
                "database", "default", "collection", "items", "token", "test"));
        var context = mock(DynamicTableFactory.Context.class);
        when(context.getCatalogTable()).thenReturn(table);
        when(context.getObjectIdentifier()).thenReturn(ObjectIdentifier.of("catalog", "default", "items"));
        when(context.getConfiguration()).thenReturn(new Configuration());
        when(context.getClassLoader()).thenReturn(getClass().getClassLoader());
        when(context.getEnrichmentOptions()).thenReturn(Map.of());

        var sink = new MilvusDynamicTableFactory().createDynamicTableSink(context);
        var provider = (SinkFunctionProvider) sink.getSinkRuntimeProvider(null);
        var function = (MilvusSinkFunction<RowData>) provider.createSinkFunction();
        var client = mock(MilvusClientV2.class);
        try (var pools = mockConstruction(MilvusClientV2Pool.class,
                (pool, ignored) -> when(pool.getClient(anyString())).thenReturn(client))) {
            function.open(new Configuration());
            function.invoke(GenericRowData.of(42L, 99L), null);
            function.invoke(GenericRowData.ofKind(RowKind.DELETE, 42L, 99L), null);
            function.close();

            verify(client).upsert(argThat(request -> {
                var row = request.getData().get(0);
                return row.size() == 2 && row.get("id").getAsLong() == 42 && row.get("qty").getAsLong() == 99;
            }));
            verify(client).delete(argThat(request -> request.getIds().equals(List.of(42L))));
        } finally {
            MilvusClientPoolUtils.closeAll();
        }
    }
}
