package com.sqlrec.utils;

import com.sqlrec.common.schema.BoundFilter;
import com.sqlrec.common.schema.TextSearchRequest;
import com.sqlrec.common.schema.TextSearchResult;
import com.sqlrec.common.schema.TextSearchable;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static org.apache.calcite.sql.fun.SqlStdOperatorTable.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TextJoinExecutorTest {
    private final TextSearchable table = mock(TextSearchable.class);
    private final JavaTypeFactoryImpl types = new JavaTypeFactoryImpl();
    private final RexBuilder rex = new RexBuilder(types);
    private final List<RelFieldCollation> order = List.of(new RelFieldCollation(0));

    @Test
    void skipsImpossibleRequestsAndRemovesTheComputedColumnBeforeAppendingHits() {
        var words = rex.makeInputRef(types.createTypeWithNullability(types.createSqlType(SqlTypeName.VARCHAR), true), 0);
        var title = rex.makeInputRef(words.getType(), 1);
        var normalized = rex.makeCall(LOWER, words);
        var guard = rex.makeCall(IS_NOT_NULL, words);
        var plan = new LookupFilterPlan(rex.makeCall(AND, guard, rex.makeCall(EQUALS, title, normalized)),
                1, List.of());
        assertEquals(2, plan.extraCount());
        var input = Linq4j.asEnumerable(List.of(new Object[]{null, false, null},
                new Object[]{"BOOK", true, "book"}));
        when(table.searchByText(any())).thenReturn(List.of(new TextSearchResult(new Object[]{"hit"}, new Object[0])));

        var row = TextJoinExecutor.execute(input, table, 3, plan, order, 5, null).single();
        assertArrayEquals(new Object[]{"BOOK", "hit"}, row);
        var captured = ArgumentCaptor.forClass(TextSearchRequest.class);
        verify(table).searchByText(captured.capture());
        var request = captured.getValue();
        assertEquals(5, request.getTopK());
        assertEquals(order, request.getOrderBy());
        assertTrue(request.getProjects().isEmpty());
        var filter = request.getFilter();
        var parameter = rex.makeDynamicParam(normalized.getType(), 1);
        assertEquals(rex.makeCall(EQUALS, rex.makeInputRef(title.getType(), 0), parameter), filter.getCondition());
        assertEquals("book", filter.value(parameter));
    }

    @Test
    void appendsProjectedValuesInOrderWithoutAssumingDouble() {
        var field = rex.makeInputRef(types.createSqlType(SqlTypeName.VARCHAR), 1);
        var plan = new LookupFilterPlan(null, 1, List.of(rex.makeCall(LOWER, field), rex.makeCall(IS_NULL, field)));
        var hit = new TextSearchResult(new Object[]{"Book"}, new Object[]{"book", false});
        when(table.searchByText(any())).thenReturn(List.of(hit));
        var row = TextJoinExecutor.execute(Linq4j.asEnumerable(List.of(1)), table, 1, plan, order, 1, null).single();
        assertArrayEquals(new Object[]{1, "Book", "book", false}, row);
    }

    @Test
    void rejectsMismatchedProjectAndResultCounts() {
        var field = rex.makeInputRef(types.createSqlType(SqlTypeName.VARCHAR), 0);
        var request = new TextSearchRequest(BoundFilter.ALL, List.of(rex.makeCall(LOWER, field)), order, 1);
        when(table.getTableName()).thenReturn("docs");
        when(table.getRowType(any())).thenReturn(types.builder().add("title", SqlTypeName.VARCHAR).build());
        when(table.searchByTextImpl(request)).thenReturn(List.of(new TextSearchResult(new Object[]{"book"}, new Object[0])));
        when(table.searchByText(request)).thenCallRealMethod();
        var error = assertThrows(IllegalArgumentException.class, () -> table.searchByText(request));
        assertTrue(error.getMessage().contains("Unexpected number of projected values"));
    }
}
