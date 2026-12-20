package com.sqlrec.udf.table;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.runtime.ReadonlyContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.MetricsUtils;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FeatureCoverageMetricsFunctionTest {
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @BeforeEach
    void registerMeters() {
        MetricsUtils.getCompositeMeterRegistry().add(meters);
    }

    @AfterEach
    void closeMeters() {
        MetricsUtils.getCompositeMeterRegistry().remove(meters);
        meters.close();
    }

    @Test
    void recordsAnEmptyBatchWithoutCreatingPerFieldCounters() {
        var fields = DataTypeUtils.getStringTypeField("title");
        var table = new CacheTable("empty_items", Linq4j.emptyEnumerable(), fields);
        new FeatureCoverageMetricsFunction().evaluate(context(), "empty_batch_test", table);

        assertEquals(1.0, meters.get(Consts.METRICS_FEATURE_EMPTY_BATCHES)
                .tags("group", "empty_batch_test", "table", "empty_items").counter().count());
        assertNull(meters.find(Consts.METRICS_FEATURE_OBSERVED).tag("group", "empty_batch_test").counter());
        assertNull(meters.find(Consts.METRICS_FEATURE_NON_MISSING).tag("group", "empty_batch_test").counter());
    }

    @Test
    void countsRowsAndTreatsNullAndEmptyFeatureValuesAsMissing() {
        var fields = List.of(
                DataTypeUtils.getRelDataTypeField("title", 0, "STRING"),
                DataTypeUtils.getRelDataTypeField("tags", 1, "ARRAY<STRING>"),
                DataTypeUtils.getRelDataTypeField("attributes", 2, "MAP<STRING, STRING>"));
        List<Object[]> rows = List.of(
                new Object[]{"film", List.of("comedy"), Map.of("language", "en")},
                new Object[]{null, List.of(), Map.of()},
                new Object[]{"short row"});
        var table = new CacheTable("items_with_features", Linq4j.asEnumerable(rows), fields);
        new FeatureCoverageMetricsFunction().evaluate(context(), "value_coverage_test", table);

        assertCounts("title", 2.0);
        assertCounts("tags", 1.0);
        assertCounts("attributes", 1.0);
        assertNull(meters.find(Consts.METRICS_FEATURE_EMPTY_BATCHES).tag("group", "value_coverage_test").counter());
    }

    private static ReadonlyContext context() {
        ReadonlyContext context = mock(ReadonlyContext.class);
        when(context.getVariables()).thenReturn(Map.of());
        return context;
    }

    private void assertCounts(String field, double expectedNonMissing) {
        String[] tags = {"group", "value_coverage_test", "table", "items_with_features", "field", field};
        assertEquals(3.0, meters.get(Consts.METRICS_FEATURE_OBSERVED).tags(tags).counter().count());
        assertEquals(expectedNonMissing, meters.get(Consts.METRICS_FEATURE_NON_MISSING).tags(tags).counter().count());
    }
}
