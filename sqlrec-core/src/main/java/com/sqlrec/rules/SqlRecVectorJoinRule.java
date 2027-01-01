package com.sqlrec.rules;

import com.sqlrec.node.SqlrecEnumerableVectorLookupJoin;
import com.sqlrec.utils.LookupJoinUtils;
import com.sqlrec.utils.VectorJoinPlanExtractor;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;

public final class SqlRecVectorJoinRule extends RelOptRule {
    SqlRecVectorJoinRule(boolean withFilter) {
        super(operand(LogicalSort.class, operand(LogicalProject.class, withFilter
                ? operand(LogicalFilter.class, operand(LogicalJoin.class, any()))
                : operand(LogicalJoin.class, any()))),
                withFilter ? "SqlRecVectorJoinRule.WithFilter" : "SqlRecVectorJoinRule.NoFilter");
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        LogicalSort sort = call.rel(0);
        LogicalProject project = call.rel(1);
        LogicalFilter filter = call.rels.length == 4 ? call.rel(2) : null;
        LogicalJoin join = call.rel(call.rels.length - 1);
        var extracted = VectorJoinPlanExtractor.extract(sort, project, filter, join);
        if (extracted.isEmpty()) return;
        var plan = extracted.get();
        var filters = plan.filters();
        var lookup = new SqlrecEnumerableVectorLookupJoin(
                convert(plan.lookup().project(filters.filterLeft(join.getLeft())), EnumerableConvention.INSTANCE),
                convert(join.getRight(), EnumerableConvention.INSTANCE), plan.lookup(),
                plan.leftEmbeddingIndex(), plan.rightEmbeddingField(), plan.topK(),
                plan.metric(), plan.scoreCall().getType(), filters.scoreFilters());
        var projects = plan.rewriteProjects(lookup.getRowType().getFieldCount() - 1);
        call.transformTo(LookupJoinUtils.project(lookup, project, projects, sort));
    }
}
