package com.sqlrec.utils;

import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.utils.FilterUtils;
import com.sqlrec.udf.SqlRecScalarFunctionImpl;
import com.sqlrec.udf.scalar.TextMatchFunction;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Extracts the document filter, connector projections and ordering for one request. */
public final class TextJoinPlanExtractor {
    private TextJoinPlanExtractor() {}

    public record TextLookupPlan(int topK, RelNode left, LookupFilterPlan lookup,
                                 List<RelFieldCollation> order, List<RexNode> output) {}

    public static Optional<TextLookupPlan> extract(
            LogicalSort sort, LogicalProject project, LogicalFilter filter, LogicalJoin join) {
        // Calcite also explores a separate Limit above a fetch-less Sort.
        // Only the combined node can implement per-input Top K.
        if (sort.fetch == null) return Optional.empty();
        if (join.getJoinType() != JoinRelType.INNER || !NodeUtils.isTrueCondition(join)) return Optional.empty();
        var table = NodeUtils.getScanTable(join.getRight());
        TextSearchable source = table == null ? null : table.unwrap(TextSearchable.class);
        if (source == null) return Optional.empty();

        RexBuilder builder = join.getCluster().getRexBuilder();
        int leftSize = join.getLeft().getRowType().getFieldCount();
        int rightSize = join.getRight().getRowType().getFieldCount();
        int topK = LookupJoinUtils.topK(sort, "Text");
        // SELECT, hidden sort keys and WHERE share one set of connector-computed columns.
        Map<RexNode, Integer> projects = new LinkedHashMap<>();
        var rewrite = new RexShuttle() {
            @Override public RexNode visitCall(RexCall call) {
                if (!isMatch(call)) return super.visitCall(call);
                RexCall score = (RexCall) FilterUtils.stripWideningVarcharCasts(call);
                validateDocumentFields(score, leftSize);
                int slot = projects.computeIfAbsent(score, key -> projects.size());
                return new RexInputRef(leftSize + rightSize + slot, call.getType());
            }
        };
        List<RexNode> output = project.getProjects().stream().map(expr -> expr.accept(rewrite)).toList();
        // Rewrite before splitting so an invalid request-only match cannot run as a local UDF.
        RexNode condition = filter == null ? null : filter.getCondition().accept(rewrite);
        var filters = LookupJoinUtils.split(builder, condition, leftSize, node -> false);
        RexNode pushed = filters.remote() == null ? builder.makeLiteral(true) : filters.remote();
        List<RelFieldCollation> order = new ArrayList<>();
        for (RelFieldCollation key : sort.getCollation().getFieldCollations()) {
            RexNode expr = output.get(key.getFieldIndex());
            if (!(expr instanceof RexInputRef ref) || ref.getIndex() < leftSize) {
                throw new IllegalArgumentException("Order text results by document columns or text match scores");
            }
            order.add(key.withFieldIndex(ref.getIndex() - leftSize));
        }
        if (order.isEmpty()) throw new IllegalArgumentException("Text lookup requires ORDER BY");

        var lookup = new LookupFilterPlan(pushed, leftSize, List.copyOf(projects.keySet()));
        order = List.copyOf(order);
        source.validateTextSearch(lookup.condition(), lookup.projects(), order);
        RelNode left = lookup.project(filters.filterLeft(join.getLeft()));
        return Optional.of(new TextLookupPlan(topK, left, lookup, order, output));
    }

    // A catalog UDF can override a built-in name. Only rewrite the actual placeholders.
    private static boolean isMatch(RexCall call) {
        return call.getOperator() instanceof SqlUserDefinedFunction udf
                && udf.getFunction() instanceof SqlRecScalarFunctionImpl scalar
                && scalar.method.getDeclaringClass() == TextMatchFunction.class;
    }

    private static void validateDocumentFields(RexCall call, int leftSize) {
        if (call.getOperands().stream().skip(1)
                .anyMatch(field -> !(field instanceof RexInputRef ref) || ref.getIndex() < leftSize)) {
            throw new IllegalArgumentException(call.getOperator().getName()
                    + " requires a document column after the search term");
        }
    }
}
