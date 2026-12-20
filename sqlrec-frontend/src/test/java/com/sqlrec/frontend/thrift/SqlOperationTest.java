package com.sqlrec.frontend.thrift;

import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.executor.SqlProcessResult;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hive.service.rpc.thrift.TFetchOrientation;
import org.apache.hive.service.rpc.thrift.TOperationState;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SqlOperationTest {
    @Test
    void takingRowsTransfersThemOnlyOnceAndKeepsTheSchema() {
        var result = SqlProcessResult.msg("one", "name");
        var rows = result.getEnumerable();
        assertSame(rows, result.takeRows());
        assertNull(result.takeRows());
        result.close();
        assertEquals("one", rows.single()[0]);
        assertEquals("name", result.getFields().getFirst().getName());
    }

    @Test
    @SuppressWarnings("unchecked")
    void closeBeforeFetchReleasesRowsWithoutOpeningACursor() {
        Enumerable<Object[]> rows = mock(Enumerable.class);
        var result = SqlProcessResult.of(rows, DataTypeUtils.getStringTypeField("name"));
        var operation = new SqlOperation(result, "query");
        operation.close();
        assertNull(result.getEnumerable());
        verifyNoInteractions(rows);
    }

    @Test
    void concurrentOrdinaryFetchesConsumeTheResultOnlyOnce() throws Exception {
        SqlOperation operation = new SqlOperation(SqlProcessResult.msg("result", "msg"), "query");
        List<SqlOperation.ResultPage> pages = fetchConcurrently(operation);
        long rowCount = pages.stream().mapToLong(page -> page.rows().getColumns().get(0).getStringVal().getValuesSize()).sum();
        assertEquals(1, rowCount);
        assertTrue(pages.stream().noneMatch(SqlOperation.ResultPage::hasMoreRows));
    }

    @Test
    void concurrentMetadataFetchesReturnDistinctPages() throws Exception {
        List<Object[]> rows = List.of(new Object[]{"one"}, new Object[]{"two"}, new Object[]{"three"});
        SqlOperation operation = SqlOperation.metadata(SqlProcessResult.of(
                Linq4j.asEnumerable(rows), DataTypeUtils.getStringTypeField("name")), "query");
        List<SqlOperation.ResultPage> pages = fetchConcurrently(operation);
        assertEquals(List.of(0L, 1L, 2L), pages.stream().map(page -> page.rows().getStartRowOffset()).sorted().toList());
        assertEquals(List.of("one", "three", "two"), pages.stream()
                .flatMap(page -> page.rows().getColumns().get(0).getStringVal().getValues().stream()).sorted().toList());
    }

    @Test
    void preservesAsyncCompletionAndRemembersPollingFailures() {
        SqlProcessResult result = mock(SqlProcessResult.class);
        when(result.isCompleted()).thenReturn(false, true).thenThrow(new IllegalStateException("execution failed"));
        SqlOperation operation = new SqlOperation(result, "query");
        assertEquals(TOperationState.RUNNING_STATE, operation.getState());
        assertEquals(TOperationState.FINISHED_STATE, operation.getState());
        assertEquals(TOperationState.ERROR_STATE, operation.getState());
        assertEquals(TOperationState.ERROR_STATE, operation.getState());
        assertTrue(operation.getMsg().contains("execution failed"));
        verify(result, times(3)).isCompleted();
    }

    @Test
    void fetchingFailedSqlSurfacesTheOriginalError() {
        for (Exception failure : List.of(new UnsupportedOperationException("unsupported statement"),
                new Exception("statement failed"))) {
            var operation = new SqlOperation(new SqlProcessResult(), "query");
            operation.fail(failure);

            assertEquals(TOperationState.ERROR_STATE, operation.getState());
            assertSame(failure, assertThrows(Exception.class,
                    () -> operation.fetch(TFetchOrientation.FETCH_NEXT, 1)));
        }
    }

    @Test
    void ordinaryConversionFailureDoesNotConsumeTheResult() throws Exception {
        assertConversionFailurePreservesRows(false);
    }

    @Test
    void metadataConversionFailureDoesNotAdvanceTheCursor() throws Exception {
        assertConversionFailurePreservesRows(true);
    }

    @Test
    void failedRewindPreservesThePreviousMetadataPosition() throws Exception {
        var fields = new ArrayList<>(List.of(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER)));
        SqlOperation operation = SqlOperation.metadata(SqlProcessResult.of(
                Linq4j.asEnumerable(List.of(new Object[]{1}, new Object[]{2})), fields), "query");
        operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
        fields.set(0, DataTypeUtils.getRelDataTypeField("id", 1, SqlTypeName.INTEGER));
        assertThrows(RuntimeException.class, () -> operation.fetch(TFetchOrientation.FETCH_FIRST, 1));
        fields.set(0, DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER));
        SqlOperation.ResultPage next = operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
        assertEquals(1, next.rows().getStartRowOffset());
        assertEquals(List.of(2), next.rows().getColumns().get(0).getI32Val().getValues());
    }

    @Test
    @SuppressWarnings("unchecked")
    void ordinaryFetchReadsOnlyOnePageAndClosesTheCursorEarly() throws Exception {
        Enumerable<Object[]> rows = mock(Enumerable.class);
        Enumerator<Object[]> cursor = mock(Enumerator.class);
        when(rows.enumerator()).thenReturn(cursor);
        when(cursor.moveNext()).thenReturn(true);
        when(cursor.current()).thenReturn(new Object[]{"one"}, new Object[]{"two"}, new Object[]{"three"});

        var result = SqlProcessResult.of(rows, DataTypeUtils.getStringTypeField("name"));
        SqlOperation operation = new SqlOperation(result, "query");
        try (operation) {
            assertThrows(UnsupportedOperationException.class, () -> operation.fetch(TFetchOrientation.FETCH_FIRST, 1));
            verify(rows, never()).enumerator();
            assertSame(rows, result.getEnumerable());
            SqlOperation.ResultPage first = operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
            assertNull(result.getEnumerable());
            assertEquals(List.of("one"), first.rows().getColumns().get(0).getStringVal().getValues());
            assertTrue(first.hasMoreRows());
            verify(cursor, times(2)).moveNext();

            assertThrows(UnsupportedOperationException.class, () -> operation.fetch(TFetchOrientation.FETCH_PRIOR, 1));
            SqlOperation.ResultPage second = operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
            assertEquals(List.of("two"), second.rows().getColumns().get(0).getStringVal().getValues());
            assertTrue(second.hasMoreRows());
            verify(cursor, times(3)).moveNext();
            verify(cursor, never()).close();
        }
        verify(rows).enumerator();
        verify(cursor).close();
    }

    @Test
    void ordinaryFetchKeepsTheUnboundedFallback() throws Exception {
        try (var operation = new SqlOperation(SqlProcessResult.of(
                Linq4j.asEnumerable(List.of(new Object[]{"one"}, new Object[]{"two"})),
                DataTypeUtils.getStringTypeField("name")), "query")) {
            var page = operation.fetch(TFetchOrientation.FETCH_NEXT, 0);
            assertEquals(List.of("one", "two"), page.rows().getColumns().get(0).getStringVal().getValues());
            assertFalse(page.hasMoreRows());
        }
    }

    @Test
    void metadataValidatesOrientationBeforePageSizeWithoutReadingRows() {
        SqlProcessResult result = mock(SqlProcessResult.class);
        SqlOperation operation = SqlOperation.metadata(result, "query");

        assertEquals("Only FETCH_NEXT and FETCH_FIRST are supported locally",
                assertThrows(UnsupportedOperationException.class,
                        () -> operation.fetch(null, 0)).getMessage());
        assertThrows(UnsupportedOperationException.class,
                () -> operation.fetch(TFetchOrientation.FETCH_PRIOR, 1));
        for (long maxRows : new long[]{0, -1}) {
            assertEquals("maxRows must be positive", assertThrows(IllegalArgumentException.class,
                    () -> operation.fetch(TFetchOrientation.FETCH_NEXT, maxRows)).getMessage());
        }
        verifyNoInteractions(result);
    }

    @Test
    void metadataCanFetchPastTheEndAndRewindWithAnUnboundedPageSize() throws Exception {
        SqlOperation operation = SqlOperation.metadata(SqlProcessResult.of(
                Linq4j.asEnumerable(List.of(new Object[]{"one"}, new Object[]{"two"})),
                DataTypeUtils.getStringTypeField("name")), "query");
        SqlOperation.ResultPage first = operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
        assertTrue(first.hasMoreRows());
        assertEquals(0, first.rows().getStartRowOffset());
        SqlOperation.ResultPage second = operation.fetch(TFetchOrientation.FETCH_NEXT, Long.MAX_VALUE);
        assertEquals(List.of("two"), second.rows().getColumns().get(0).getStringVal().getValues());
        assertEquals(1, second.rows().getStartRowOffset());
        assertFalse(second.hasMoreRows());
        SqlOperation.ResultPage exhausted = operation.fetch(TFetchOrientation.FETCH_NEXT, Long.MAX_VALUE);
        assertEquals(2, exhausted.rows().getStartRowOffset());
        assertTrue(exhausted.rows().getColumns().get(0).getStringVal().getValues().isEmpty());
        assertFalse(exhausted.hasMoreRows());
        SqlOperation.ResultPage rewind = operation.fetch(TFetchOrientation.FETCH_FIRST, Long.MAX_VALUE);
        assertEquals(0, rewind.rows().getStartRowOffset());
        assertEquals(List.of("one", "two"), rewind.rows().getColumns().get(0).getStringVal().getValues());
        assertFalse(rewind.hasMoreRows());
    }

    @Test
    void metadataWithNoRowsReturnsEmptyPagesForBothOrientations() throws Exception {
        SqlOperation operation = SqlOperation.metadata(SqlProcessResult.of(
                null, DataTypeUtils.getStringTypeField("name")), "query");
        for (TFetchOrientation orientation : new TFetchOrientation[]{
                TFetchOrientation.FETCH_NEXT, TFetchOrientation.FETCH_FIRST}) {
            SqlOperation.ResultPage page = operation.fetch(orientation, 1);
            assertEquals(0, page.rows().getStartRowOffset());
            assertTrue(page.rows().getColumns().get(0).getStringVal().getValues().isEmpty());
            assertFalse(page.hasMoreRows());
        }
    }

    private static void assertConversionFailurePreservesRows(boolean metadata) throws Exception {
        Object[] row = {1};
        var fields = new ArrayList<>(List.of(DataTypeUtils.getRelDataTypeField("id", 1, SqlTypeName.INTEGER)));
        SqlProcessResult result = SqlProcessResult.of(Linq4j.asEnumerable(List.<Object[]>of(row)), fields);
        SqlOperation operation = metadata ? SqlOperation.metadata(result, "query") : new SqlOperation(result, "query");
        assertThrows(RuntimeException.class, () -> operation.fetch(TFetchOrientation.FETCH_NEXT, 1));
        fields.set(0, DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER));
        SqlOperation.ResultPage page = operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
        assertEquals(0, page.rows().getStartRowOffset());
        assertEquals(List.of(1), page.rows().getColumns().get(0).getI32Val().getValues());
    }

    private static List<SqlOperation.ResultPage> fetchConcurrently(SqlOperation operation) throws Exception {
        var workers = Executors.newFixedThreadPool(3);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var futures = new ArrayList<java.util.concurrent.Future<SqlOperation.ResultPage>>();
            for (int i = 0; i < 3; i++) {
                futures.add(workers.submit(() -> {
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return operation.fetch(TFetchOrientation.FETCH_NEXT, 1);
                }));
            }
            start.countDown();
            List<SqlOperation.ResultPage> pages = new ArrayList<>();
            for (var future : futures) {
                pages.add(future.get(5, TimeUnit.SECONDS));
            }
            return pages;
        } finally {
            start.countDown();
            workers.shutdownNow();
        }
    }
}
