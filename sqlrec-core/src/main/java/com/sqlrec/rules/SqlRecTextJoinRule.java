package com.sqlrec.rules;

import com.sqlrec.node.SqlrecEnumerableTextLookupJoin;
import com.sqlrec.utils.LookupJoinUtils;
import com.sqlrec.utils.TextJoinPlanExtractor;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;

final class SqlRecTextJoinRule extends RelOptRule {
    SqlRecTextJoinRule(boolean withFilter) {
        super(operand(LogicalSort.class, operand(LogicalProject.class, withFilter
                ? operand(LogicalFilter.class, operand(LogicalJoin.class, any()))
                : operand(LogicalJoin.class, any()))),
                withFilter ? "SqlRecTextJoinRule.WithFilter" : "SqlRecTextJoinRule.NoFilter");
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        LogicalSort sort = call.rel(0);
        LogicalProject project = call.rel(1);
        LogicalFilter filter = call.rels.length == 4 ? call.rel(2) : null;
        LogicalJoin join = call.rel(call.rels.length - 1);
        var extracted = TextJoinPlanExtractor.extract(sort, project, filter, join);
        if (extracted.isEmpty()) return;
        var plan = extracted.get();
        var filters = plan.filters();
        var lookup = new SqlrecEnumerableTextLookupJoin(
                convert(plan.lookup().project(filters.filterLeft(join.getLeft())), EnumerableConvention.INSTANCE),
                convert(join.getRight(), EnumerableConvention.INSTANCE), plan.lookup(),
                plan.order(), filters.scoreFilters(), plan.topK());
        call.transformTo(LookupJoinUtils.project(lookup, project, plan.projects(), sort));
    }
}
