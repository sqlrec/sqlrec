package com.sqlrec.utils;

import com.sqlrec.common.schema.TextSearchRequest;
import com.sqlrec.common.schema.TextSearchResult;
import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.runtime.ExecutionMetrics;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexCall;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

public final class TextJoinExecutor {
    private TextJoinExecutor() {}

    public static <T> Enumerable<Object[]> execute(
            Enumerable<T> left, TextSearchable table, int leftSize, LookupFilterPlan plan,
            List<RelFieldCollation> orderBy, List<RexCall> scoreFilters, int topK,
            DataContext context) {
        if (topK <= 0) throw new IllegalArgumentException("topK must be greater than zero");
        int effectiveTopK = LookupJoinUtils.resolveRecallTopK(context, table.getTableName(), topK);
        if (effectiveTopK == 0) return Linq4j.emptyEnumerable();

        return left.selectMany(value -> {
            Object[] input = LookupJoinUtils.inputRow(value, leftSize);
            Double minScore = LookupJoinUtils.threshold(scoreFilters, input);
            if (minScore == null && !scoreFilters.isEmpty()) return Linq4j.emptyEnumerable();
            if (minScore != null && minScore < 0) {
                throw new IllegalArgumentException("Text minimum score must be non-negative");
            }
            var bound = plan.bind(input);
            if (bound.matchesNothing()) return Linq4j.emptyEnumerable();
            int width = input.length - plan.extraCount();
            try {
                var request = new TextSearchRequest(bound, plan.scores(), orderBy, minScore, effectiveTopK);
                var hits = table.searchByText(request);
                return Linq4j.asEnumerable(hits).select(hit -> join(input, width, hit));
            } catch (RuntimeException e) {
                if (e instanceof IllegalArgumentException || e instanceof UnsupportedOperationException
                        || !KvJoinUtils.canIgnoreJoinFailure(context, e)) throw e;
                ExecutionMetrics.recordJoinFallback(table.getTableName(), "text", "empty", 1, 0);
                LoggerFactory.getLogger(TextJoinExecutor.class).warn("Text lookup failed for one input", e);
                return Linq4j.emptyEnumerable();
            }
        });
    }

    private static Object[] join(Object[] left, int width, TextSearchResult hit) {
        int offset = width + hit.row.length;
        Object[] row = Arrays.copyOf(left, offset + hit.scores.length, Object[].class);
        System.arraycopy(hit.row, 0, row, width, hit.row.length);
        for (int i = 0; i < hit.scores.length; i++) row[offset + i] = hit.scores[i];
        return row;
    }
}
