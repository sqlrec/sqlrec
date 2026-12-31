package com.sqlrec.utils;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.schema.TextSearchRequest;
import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.schema.VectorSearchRequest;
import com.sqlrec.common.schema.VectorSearchable;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.SqlRecDataContextImpl;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexNode;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RecallRatioTest {
    private final ExecuteContextImpl execution = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
    private final SqlRecDataContextImpl context = new SqlRecDataContextImpl(Map.of(), execution);

    @Test
    void matchesOnlyTheConfiguredTableAndDatabase() {
        execution.setVariable("RECALL_RATIO.items", "0");
        execution.setVariable("RECALL_RATIO.shop.items", "0.5");

        assertEquals(0, LookupJoinUtils.resolveRecallTopK(context, "items", 200));
        assertEquals(100, LookupJoinUtils.resolveRecallTopK(context, "shop.items", 200));
        assertEquals(200, LookupJoinUtils.resolveRecallTopK(context, "other.items", 200));
        assertEquals(200, LookupJoinUtils.resolveRecallTopK(null, "items", 200));
    }

    @Test
    void roundsDownWithoutDisablingSmallLookupsOrOverflowing() {
        execution.setVariable("RECALL_RATIO.items", "0.001");
        assertEquals(1, LookupJoinUtils.resolveRecallTopK(context, "items", 1));
        execution.setVariable("RECALL_RATIO.items", "0.125");
        assertEquals(12, LookupJoinUtils.resolveRecallTopK(context, "items", 100));
        execution.setVariable("RECALL_RATIO.items", "0.5");
        assertEquals(3, LookupJoinUtils.resolveRecallTopK(context, "items", 7));
        assertEquals(Integer.MAX_VALUE / 2, LookupJoinUtils.resolveRecallTopK(context, "items", Integer.MAX_VALUE));
        execution.setVariable("RECALL_RATIO.items", "1.0");
        assertEquals(Integer.MAX_VALUE, LookupJoinUtils.resolveRecallTopK(context, "items", Integer.MAX_VALUE));
    }

    @Test
    void disablingRecallDoesNotMakeAnInvalidLimitValid() {
        execution.setVariable("RECALL_RATIO.items", "0");
        TextSearchable text = mock(TextSearchable.class);
        VectorSearchable vector = mock(VectorSearchable.class);
        when(text.getTableName()).thenReturn("items");
        when(vector.getTableName()).thenReturn("items");
        assertThrows(IllegalArgumentException.class, () -> TextJoinExecutor.execute(
                Linq4j.emptyEnumerable(), text, 1, mock(RexNode.class), List.of(),
                List.of(new RelFieldCollation(0)), List.of(), 0, context));
        assertThrows(IllegalArgumentException.class, () -> VectorJoinExecutor.execute(
                Linq4j.emptyEnumerable(), vector, null, 0, "embedding", -1, context));
    }

    @Test
    @SilenceLoggers(LookupJoinUtils.class)
    void ignoresMalformedAndOutOfRangeRatios() {
        for (String value : List.of(
                "-0.01", "1.01", "50", "", "50%", "invalid", "NaN", "Infinity", "-Infinity")) {
            execution.setVariable("RECALL_RATIO.items", value);
            assertEquals(10, LookupJoinUtils.resolveRecallTopK(context, "items", 10), value);
        }
    }

    @Test
    @SilenceLoggers(LookupJoinUtils.class)
    void invalidRatiosKeepTheOriginalLimitForBothBackends() {
        TextSearchable text = mock(TextSearchable.class);
        VectorSearchable vector = mock(VectorSearchable.class);
        when(text.getTableName()).thenReturn("docs");
        when(vector.getTableName()).thenReturn("items");
        execution.setVariable("RECALL_RATIO.docs", "bad");
        execution.setVariable("RECALL_RATIO.items", "1.5");

        textLookup(text).count();
        vectorLookup(vector).count();

        verify(text, times(2)).searchByText(argThat(request -> request.getTopK() == 10));
        verify(vector, times(2)).searchByEmbedding(argThat(request -> request.getTopK() == 10));
    }

    @Test
    void pushesDownOneLimitPerJoinAndReadsChangesOnTheNextExecution() {
        TextSearchable text = mock(TextSearchable.class);
        VectorSearchable vector = mock(VectorSearchable.class);
        when(text.getTableName()).thenReturn("docs");
        when(vector.getTableName()).thenReturn("shop.items");
        execution.setVariable("RECALL_RATIO.docs", "0.5");
        execution.setVariable("RECALL_RATIO.shop.items", "0.2");

        var textRows = textLookup(text);
        var vectorRows = vectorLookup(vector);
        // Change the settings before consuming the lazy results of the first execution.
        execution.setVariable("RECALL_RATIO.docs", "1.0");
        execution.setVariable("RECALL_RATIO.shop.items", null);
        textRows.count();
        vectorRows.count();
        textLookup(text).count();
        vectorLookup(vector).count();

        var texts = ArgumentCaptor.forClass(TextSearchRequest.class);
        verify(text, times(4)).searchByText(texts.capture());
        assertEquals(List.of(5, 5, 10, 10),
                texts.getAllValues().stream().map(TextSearchRequest::getTopK).toList());

        var vectors = ArgumentCaptor.forClass(VectorSearchRequest.class);
        verify(vector, times(4)).searchByEmbedding(vectors.capture());
        assertEquals(List.of(2, 2, 10, 10),
                vectors.getAllValues().stream().map(VectorSearchRequest::getTopK).toList());
    }

    @Test
    void zeroReturnsEmptyWithoutSearchingEitherBackend() {
        TextSearchable text = mock(TextSearchable.class);
        VectorSearchable vector = mock(VectorSearchable.class);
        when(text.getTableName()).thenReturn("docs");
        when(vector.getTableName()).thenReturn("items");
        execution.setVariable("RECALL_RATIO.docs", "0.0");
        execution.setVariable("RECALL_RATIO.items", "0");

        assertEquals(0, textLookup(text).count());
        assertEquals(0, vectorLookup(vector).count());
        verify(text, never()).searchByText(any());
        verify(vector, never()).searchByEmbedding(any());
    }

    private Enumerable<Object[]> textLookup(TextSearchable table) {
        return TextJoinExecutor.execute(Linq4j.asEnumerable(List.of("book", "music")), table, 1,
                mock(RexNode.class), List.of(), List.of(new RelFieldCollation(0)), List.of(), 10, context);
    }

    private Enumerable<Object[]> vectorLookup(VectorSearchable table) {
        return VectorJoinExecutor.execute(Linq4j.asEnumerable(List.of(List.of(0.1f), List.of(0.2f))),
                table, null, 0, "embedding", 10, context);
    }
}
