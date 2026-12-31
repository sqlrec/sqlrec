package com.sqlrec.utils;

import com.sqlrec.common.schema.VectorSearchRequest.VectorSearchMetric;
import com.sqlrec.common.schema.VectorSearchable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/** Extracts the supported vector lookup shape from a Calcite logical plan. */
public final class VectorJoinPlanExtractor {
    private VectorJoinPlanExtractor() {
    }

    public static Optional<VectorLookupPlan> extract(
            LogicalSort sort,
            LogicalProject project,
            LogicalFilter filter,
            LogicalJoin join) {
        if (join.getJoinType() != JoinRelType.INNER || !NodeUtils.isTrueCondition(join)) {
            return Optional.empty();
        }
        var table = NodeUtils.getScanTable(join.getRight());
        VectorSearchable vectorTable = table == null ? null : table.unwrap(VectorSearchable.class);
        if (vectorTable == null) {
            return Optional.empty();
        }
        // Calcite also explores a separate Limit above a fetch-less Sort.
        // Only the combined node can implement per-input Top K.
        if (sort.fetch == null) return Optional.empty();

        List<RelFieldCollation> sortFields = sort.getCollation().getFieldCollations();
        List<RexNode> projects = project.getProjects();
        VectorSort vectorSort = sortFields.stream()
                .mapToInt(RelFieldCollation::getFieldIndex)
                .filter(index -> index >= 0 && index < projects.size())
                .mapToObj(index -> extractVectorSort(projects.get(index), join))
                .filter(Objects::nonNull)
                .findFirst().orElse(null);
        if (vectorSort == null) {
            return Optional.empty();
        }
        if (sortFields.size() != 1) {
            throw new IllegalArgumentException("Vector lookup only supports one ORDER BY expression");
        }
        VectorSearchMetric metric = vectorSort.metric();
        boolean distance = metric == VectorSearchMetric.L2;
        var direction = distance ? RelFieldCollation.Direction.ASCENDING : RelFieldCollation.Direction.DESCENDING;
        // Legacy ip() delegates to the index, whose metric is unknown at planning time.
        if (metric != VectorSearchMetric.INDEX_DEFAULT && sortFields.getFirst().getDirection() != direction) {
            throw new IllegalArgumentException(metric + " lookup requires ORDER BY "
                    + (distance ? "ASC" : "DESC"));
        }
        int topK = LookupJoinUtils.topK(sort, "Vector");
        int leftSize = join.getLeft().getRowType().getFieldCount();
        int rightSize = join.getRight().getRowType().getFieldCount();
        var filters = LookupJoinUtils.split(join.getCluster().getRexBuilder(),
                filter == null ? null : filter.getCondition(), leftSize, vectorSort.score()::equals);
        if (filters.remote() != null && !vectorTable.supportsJoinFilter(filters.remote(), leftSize, rightSize)) {
            throw new IllegalArgumentException("Unsupported vector lookup filter: " + filters.remote());
        }
        for (RexCall cmp : filters.scoreFilters()) {
            if (metric == VectorSearchMetric.INDEX_DEFAULT) {
                throw new IllegalArgumentException("Use inner_product, cosine or l2 for a vector score threshold");
            }
            if (!cmp.isA(distance ? SqlKind.LESS_THAN_OR_EQUAL : SqlKind.GREATER_THAN_OR_EQUAL)) {
                throw new IllegalArgumentException("Expected l2(...) <= distance or similarity >= minimum: " + cmp);
            }
        }
        return Optional.of(new VectorLookupPlan(vectorSort.leftIndex(), vectorSort.rightName(),
                topK, metric, filters, vectorSort.score(), projects));
    }

    private record VectorSort(RexCall score, VectorSearchMetric metric, int leftIndex, String rightName) {}

    private static VectorSort extractVectorSort(RexNode expression, LogicalJoin join) {
        if (!(expression instanceof RexCall call) || call.getOperands().size() != 2
                || !(call.getOperands().get(0) instanceof RexInputRef a)
                || !(call.getOperands().get(1) instanceof RexInputRef b)) {
            return null;
        }

        VectorSearchMetric metric = switch (call.getOperator().getName().toLowerCase(Locale.ROOT)) {
            case "ip" -> VectorSearchMetric.INDEX_DEFAULT;
            case "inner_product" -> VectorSearchMetric.IP;
            case "cosine" -> VectorSearchMetric.COSINE;
            case "l2" -> VectorSearchMetric.L2;
            default -> null;
        };
        if (metric == null) {
            return null;
        }

        int first = a.getIndex();
        int second = b.getIndex();
        int leftFieldCount = join.getLeft().getRowType().getFieldCount();
        int rightFieldCount = join.getRight().getRowType().getFieldCount();

        int leftIndex;
        int rightIndex;
        if (first < leftFieldCount && second >= leftFieldCount) {
            leftIndex = first;
            rightIndex = second - leftFieldCount;
        } else if (second < leftFieldCount && first >= leftFieldCount) {
            leftIndex = second;
            rightIndex = first - leftFieldCount;
        } else {
            return null;
        }
        if (leftIndex < 0 || rightIndex < 0 || rightIndex >= rightFieldCount) {
            return null;
        }

        String rightName = join.getRight().getRowType().getFieldNames().get(rightIndex);
        return new VectorSort(call, metric, leftIndex, rightName);
    }

    public record VectorLookupPlan(int leftEmbeddingIndex, String rightEmbeddingField, int topK,
                                   VectorSearchMetric metric, LookupJoinUtils.Filters filters,
                                   RexCall scoreCall, List<RexNode> projects) {
        public List<RexNode> rewriteProjects(int scoreFieldIndex) {
            var scoreRef = new RexInputRef(scoreFieldIndex, scoreCall.getType());
            var rewrite = new RexShuttle() {
                @Override public RexNode visitCall(RexCall call) {
                    return call.equals(scoreCall) ? scoreRef : super.visitCall(call);
                }
            };
            return projects.stream().map(p -> p.accept(rewrite)).toList();
        }
    }
}
