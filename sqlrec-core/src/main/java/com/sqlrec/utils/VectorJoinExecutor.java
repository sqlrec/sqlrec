package com.sqlrec.utils;

import com.sqlrec.common.schema.VectorSearchRequest;
import com.sqlrec.common.schema.VectorSearchRequest.VectorSearchMetric;
import com.sqlrec.common.schema.VectorSearchResult;
import com.sqlrec.common.schema.VectorSearchable;
import com.sqlrec.common.utils.VectorMathUtils;
import com.sqlrec.runtime.ExecutionMetrics;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rex.RexCall;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/** Executes a vector lookup join. Planner-specific extraction lives elsewhere. */
public final class VectorJoinExecutor {
    private static final Logger log = LoggerFactory.getLogger(VectorJoinExecutor.class);

    private VectorJoinExecutor() {
    }

    public static <T> Enumerable<Object[]> execute(
            Enumerable<T> left, VectorSearchable table, LookupFilterPlan plan, int leftEmbeddingIndex,
            String vectorField, int topK, DataContext context) {
        return execute(left, table, -1, plan == null ? LookupFilterPlan.EMPTY : plan, leftEmbeddingIndex, vectorField,
                VectorSearchMetric.INDEX_DEFAULT, List.of(), topK, context);
    }

    public static <T> Enumerable<Object[]> execute(
            Enumerable<T> left, VectorSearchable table, int leftSize, LookupFilterPlan plan,
            int leftEmbeddingIndex, String vectorField, VectorSearchMetric metric,
            List<RexCall> scoreFilters, int topK, DataContext context) {
        if (left == null) throw new IllegalArgumentException("left input is null");
        if (table == null) throw new IllegalArgumentException("right table is null");
        if (topK <= 0) throw new IllegalArgumentException("topK must be greater than zero");
        int effectiveTopK = LookupJoinUtils.resolveRecallTopK(context, table.getTableName(), topK);
        if (effectiveTopK == 0) return Linq4j.emptyEnumerable();

        return left.selectMany(value -> {
            Object[] input = LookupJoinUtils.inputRow(value, leftSize);
            if (leftEmbeddingIndex < 0 || leftEmbeddingIndex >= input.length) {
                throw new IllegalArgumentException("leftEmbeddingIndex is out of bounds: " + leftEmbeddingIndex);
            }
            Object embedding = input[leftEmbeddingIndex];
            if (embedding == null) return Linq4j.emptyEnumerable();
            Double threshold = LookupJoinUtils.threshold(scoreFilters, input);
            if (threshold == null && !scoreFilters.isEmpty()) return Linq4j.emptyEnumerable();

            var bound = plan.bind(input);
            if (bound.matchesNothing()) return Linq4j.emptyEnumerable();
            int width = input.length - plan.extraCount();
            try {
                var request = new VectorSearchRequest(VectorMathUtils.convertToFloatVec(embedding),
                        vectorField, bound, effectiveTopK, metric);
                var matches = table.searchByEmbedding(request);
                if (matches == null || matches.isEmpty()) return Linq4j.emptyEnumerable();
                // Only bounds that discard the tail of the ranking are allowed.
                // Applying them here cannot hide a qualifying hit outside Top K.
                var hits = Linq4j.asEnumerable(matches);
                if (threshold != null) {
                    hits = hits.where(hit -> metric == VectorSearchMetric.L2
                            ? hit.getScore() <= threshold : hit.getScore() >= threshold);
                }
                return hits.select(hit -> join(input, width, hit));
            } catch (RuntimeException e) {
                if (e instanceof IllegalArgumentException || e instanceof UnsupportedOperationException
                        || !KvJoinUtils.canIgnoreJoinFailure(context, e)) throw e;
                ExecutionMetrics.recordJoinFallback(table.getTableName(), "vector", "empty", 1, 0);
                log.warn("Vector lookup failed for one input", e);
                return Linq4j.emptyEnumerable();
            }
        });
    }

    private static Object[] join(Object[] leftRow, int width, VectorSearchResult match) {
        Object[] rightRow = match.getRow();
        Object[] joined = new Object[width + rightRow.length + 1];
        System.arraycopy(leftRow, 0, joined, 0, width);
        System.arraycopy(rightRow, 0, joined, width, rightRow.length);
        joined[joined.length - 1] = match.getScore();
        return joined;
    }
}
