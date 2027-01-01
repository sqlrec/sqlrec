package com.sqlrec.utils;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.SqlRecDataContextImpl;
import org.apache.calcite.jdbc.CalciteSchema;
import com.sqlrec.common.schema.VectorSearchRequest;
import com.sqlrec.common.schema.VectorSearchResult;
import com.sqlrec.common.schema.VectorSearchable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class VectorJoinExecutorTest {
    private boolean originalIgnoreJoinQueryException;

    @BeforeEach
    public void setUp() {
        originalIgnoreJoinQueryException =
                SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION.getDefaultValue();
    }

    @AfterEach
    public void tearDown() {
        SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION
                .setDefaultValue(originalIgnoreJoinQueryException);
    }

    @Test
    public void joinsFullRightRowAndScore() {
        Object[] leftRow = new Object[]{1, Arrays.asList(0.1f, 0.2f)};
        VectorSearchable rightTable = mock(VectorSearchable.class);
        when(rightTable.searchByEmbedding(any())).thenReturn(Collections.singletonList(
                new VectorSearchResult(new Object[]{100, "book"}, 0.95d)));

        Enumerable<Object[]> result = VectorJoinExecutor.execute(
                Linq4j.asEnumerable(Collections.singletonList(leftRow)),
                rightTable,
                null,
                1,
                "embedding",
                10, null);

        assertArrayEquals(
                new Object[]{1, leftRow[1], 100, "book", 0.95d},
                result.single());
    }

    @Test
    public void passesFilterAndTopKToEveryLookup() {
        var builder = new RexBuilder(new JavaTypeFactoryImpl());
        var type = builder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
        var comparison = builder.makeCall(SqlStdOperatorTable.EQUALS,
                builder.makeInputRef(type, 2), builder.makeInputRef(type, 0));
        var filterMarker = new LookupFilterPlan(comparison, 2, List.of());
        VectorSearchable rightTable = mock(VectorSearchable.class);
        when(rightTable.searchByEmbedding(any())).thenReturn(Collections.emptyList());
        Enumerable<Object[]> left = Linq4j.asEnumerable(Arrays.asList(
                new Object[]{1, Arrays.asList(0.1f, 0.2f)},
                new Object[]{2, Arrays.asList(0.3f, 0.4f)}));

        VectorJoinExecutor.execute(
                left, rightTable, filterMarker, 1, "item_embedding", 7, null).count();

        ArgumentCaptor<VectorSearchRequest> captor =
                ArgumentCaptor.forClass(VectorSearchRequest.class);
        verify(rightTable, org.mockito.Mockito.times(2)).searchByEmbedding(captor.capture());
        var parameter = builder.makeDynamicParam(type, 0);
        var expected = builder.makeCall(SqlStdOperatorTable.EQUALS, builder.makeInputRef(type, 0), parameter);
        for (VectorSearchRequest request : captor.getAllValues()) {
            assertEquals("item_embedding", request.getVectorField());
            assertEquals(7, request.getTopK());
            assertEquals(expected, request.getFilter().getCondition());
        }
        var first = captor.getAllValues().get(0);
        var second = captor.getAllValues().get(1);
        assertEquals(List.of(.1f, .2f), first.getEmbedding());
        assertEquals(1, first.getFilter().value(parameter));
        assertEquals(List.of(.3f, .4f), second.getEmbedding());
        assertEquals(2, second.getFilter().value(parameter));
    }

    @Test
    void skipsFalseAndUnknownGuardsBeforeVectorSearch() {
        var rex = new RexBuilder(new JavaTypeFactoryImpl());
        var types = rex.getTypeFactory();
        var flag = rex.makeInputRef(types.createTypeWithNullability(types.createSqlType(SqlTypeName.BOOLEAN), true), 0);
        var active = rex.makeInputRef(flag.getType(), 2);
        var plan = new LookupFilterPlan(rex.makeCall(SqlStdOperatorTable.AND, flag, active), 2, List.of());
        var table = mock(VectorSearchable.class);
        var left = Linq4j.asEnumerable(List.of(new Object[]{false, List.of(.1f)},
                new Object[]{null, List.of(.2f)}, new Object[]{true, List.of(.3f)}));
        when(table.searchByEmbedding(any())).thenReturn(List.of(new VectorSearchResult(new Object[]{42}, .8d)));

        var result = VectorJoinExecutor.execute(left, table, plan, 1, "embedding", 1, null).single();
        assertArrayEquals(new Object[]{true, List.of(.3f), 42, .8d}, result);
        var request = ArgumentCaptor.forClass(VectorSearchRequest.class);
        verify(table).searchByEmbedding(request.capture());
        assertEquals(flag, request.getValue().getFilter().getCondition());
    }

    @Test
    public void appliesTopKPerLeftRowInsteadOfGlobally() {
        VectorSearchable rightTable = mock(VectorSearchable.class);
        when(rightTable.searchByEmbedding(any())).thenAnswer(invocation -> {
            VectorSearchRequest request = invocation.getArgument(0);
            int leftId = request.getEmbedding().getFirst() < 0.2f ? 1 : 2;
            return Arrays.asList(
                    new VectorSearchResult(new Object[]{leftId + "-first"}, 0.9d),
                    new VectorSearchResult(new Object[]{leftId + "-second"}, 0.8d));
        });
        Enumerable<Object[]> left = Linq4j.asEnumerable(Arrays.asList(
                new Object[]{1, Arrays.asList(0.1f, 0.2f)},
                new Object[]{2, Arrays.asList(0.3f, 0.4f)}));

        List<Object[]> rows = VectorJoinExecutor.execute(
                left, rightTable, null, 1, "embedding", 2, null).toList();

        assertEquals(4, rows.size());
        assertArrayEquals(
                new Object[]{1, Arrays.asList(0.1f, 0.2f), "1-first", 0.9d},
                rows.get(0));
        assertArrayEquals(
                new Object[]{2, Arrays.asList(0.3f, 0.4f), "2-second", 0.8d},
                rows.get(3));
    }

    @Test
    public void rejectsNonPositiveTopKBeforeCallingRightTable() {
        VectorSearchable rightTable = mock(VectorSearchable.class);
        Enumerable<Object[]> left = Linq4j.asEnumerable(Collections.singletonList(
                new Object[]{1, Arrays.asList(0.1f, 0.2f)}));

        for (int topK : List.of(0, -1)) {
            assertThrows(IllegalArgumentException.class, () -> VectorJoinExecutor.execute(
                    left, rightTable, null, 1, "embedding", topK, null).count());
        }
        verify(rightTable, never()).searchByEmbedding(any());
    }

    @Test
    public void skipsNullEmbeddingWithoutCallingRightTable() {
        VectorSearchable rightTable = mock(VectorSearchable.class);

        Enumerable<Object[]> result = VectorJoinExecutor.execute(
                Linq4j.asEnumerable(Collections.singletonList(new Object[]{1, null})),
                rightTable,
                null,
                1,
                "embedding",
                10, null);

        assertEquals(0, result.count());
        verify(rightTable, never()).searchByEmbedding(any());
    }

    @Test
    public void treatsNullSearchResultAsNoMatch() {
        VectorSearchable rightTable = mock(VectorSearchable.class);
        when(rightTable.searchByEmbedding(any())).thenReturn(null);

        Enumerable<Object[]> result = VectorJoinExecutor.execute(
                Linq4j.asEnumerable(Collections.singletonList(
                        new Object[]{1, Arrays.asList(0.1f, 0.2f)})),
                rightTable,
                null,
                1,
                "embedding",
                10, null);

        assertEquals(0, result.count());
    }

    @Test
    @SilenceLoggers(VectorJoinExecutor.class)
    public void ignoresLookupFailureWhenConfigured() {
        SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION.setDefaultValue(true);
        VectorSearchable rightTable = mock(VectorSearchable.class);
        doThrow(new RuntimeException("search failed"))
                .when(rightTable).searchByEmbedding(any());

        Enumerable<Object[]> result = VectorJoinExecutor.execute(
                Linq4j.asEnumerable(Collections.singletonList(
                        new Object[]{1, Arrays.asList(0.1f, 0.2f)})),
                rightTable,
                null,
                1,
                "embedding",
                10, null);

        assertEquals(0, result.count());
    }

    @Test
    public void propagatesCancellationAndTimeoutWhenLookupFailuresAreIgnored() {
        SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION.setDefaultValue(true);
        for (RuntimeException failure : List.of(
                new CancellationException(), new RuntimeException(new TimeoutException()),
                new RuntimeException(new InterruptedException()))) {
            VectorSearchable rightTable = mock(VectorSearchable.class);
            when(rightTable.searchByEmbedding(any())).thenThrow(failure);
            Enumerable<Object[]> result = VectorJoinExecutor.execute(
                    Linq4j.singletonEnumerable(new Object[]{List.of(0.1f, 0.2f)}),
                    rightTable, null, 0, "embedding", 10, null);

            assertSame(failure, assertThrows(RuntimeException.class, result::count));
        }
    }

    @Test
    public void rethrowsLookupFailureWhenConfigured() {
        SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION.setDefaultValue(false);
        VectorSearchable rightTable = mock(VectorSearchable.class);
        doThrow(new RuntimeException("search failed"))
                .when(rightTable).searchByEmbedding(any());

        RuntimeException exception = assertThrows(RuntimeException.class, () ->
                VectorJoinExecutor.execute(
                        Linq4j.asEnumerable(Collections.singletonList(
                                new Object[]{1, Arrays.asList(0.1f, 0.2f)})),
                        rightTable,
                        null,
                        1,
                        "embedding",
                        10, null).count());

        assertEquals("search failed", exception.getMessage());
    }

    @Test
    public void executionContextOverridesDefault() {
        SqlRecConfigs.IGNORE_JOIN_QUERY_EXCEPTION.setDefaultValue(true);
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        ExecuteContextImpl executeContext = new ExecuteContextImpl(schema);
        executeContext.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
        SqlRecDataContextImpl dataContext = new SqlRecDataContextImpl(
                Collections.emptyMap(), executeContext);
        VectorSearchable rightTable = mock(VectorSearchable.class);
        doThrow(new RuntimeException("search failed"))
                .when(rightTable).searchByEmbedding(any());

        RuntimeException exception = assertThrows(RuntimeException.class, () ->
                VectorJoinExecutor.execute(
                        Linq4j.asEnumerable(Collections.singletonList(
                                new Object[]{1, Arrays.asList(0.1f, 0.2f)})),
                        rightTable,
                        null,
                        1,
                        "embedding",
                        10,
                        dataContext).count());
        assertEquals("search failed", exception.getMessage());
    }

    @Test
    public void rejectsMissingLeftInput() {
        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> VectorJoinExecutor.execute(null, null, null, 0, "embedding", 10, null));

        assertEquals("left input is null", exception.getMessage());
    }

    @Test
    public void rejectsMissingRightTable() {
        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> VectorJoinExecutor.execute(
                        Linq4j.emptyEnumerable(), null, null, 0, "embedding", 10, null));

        assertEquals("right table is null", exception.getMessage());
    }

    @Test
    public void rejectsEmbeddingIndexOutsideLeftRow() {
        VectorSearchable rightTable = mock(VectorSearchable.class);
        Enumerable<Object[]> left = Linq4j.asEnumerable(Collections.singletonList(
                new Object[]{1, Arrays.asList(0.1f, 0.2f)}));

        IllegalArgumentException negative = assertThrows(
                IllegalArgumentException.class,
                () -> VectorJoinExecutor.execute(
                        left, rightTable, null, -1, "embedding", 10, null).count());
        assertEquals("leftEmbeddingIndex is out of bounds: -1", negative.getMessage());

        IllegalArgumentException tooLarge = assertThrows(
                IllegalArgumentException.class,
                () -> VectorJoinExecutor.execute(
                        left, rightTable, null, 2, "embedding", 10, null).count());
        assertEquals("leftEmbeddingIndex is out of bounds: 2", tooLarge.getMessage());
        verify(rightTable, never()).searchByEmbedding(any());
    }

    @Test
    public void supportsScalarEnumerableRows() {
        VectorSearchable rightTable = mock(VectorSearchable.class);
        when(rightTable.searchByEmbedding(any())).thenReturn(Collections.singletonList(
                new VectorSearchResult(new Object[]{100}, 0.95d)));
        List<Float> embedding = Arrays.asList(0.1f, 0.2f);

        Object[] row = VectorJoinExecutor.execute(
                Linq4j.asEnumerable(Collections.singletonList(embedding)),
                rightTable,
                null,
                0,
                "embedding",
                1, null).single();

        assertArrayEquals(new Object[]{embedding, 100, 0.95d}, row);
    }
}
