package com.sqlrec.node;

import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.TextJoinExecutor;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.adapter.enumerable.PhysTypeImpl;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCost;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.BiRel;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.List;

/** The right scan identifies the index. Only the left input is enumerated. */
public final class SqlrecEnumerableTextLookupJoin extends BiRel implements EnumerableRel {
    private final RexNode filterCondition;
    private final List<RexCall> scores;
    private final List<RelFieldCollation> orderBy;
    private final List<RexCall> scoreFilters;
    private final int topK;

    public SqlrecEnumerableTextLookupJoin(
            RelNode left, RelNode right, RexNode filterCondition, List<RexCall> scores,
            List<RelFieldCollation> orderBy, List<RexCall> scoreFilters, int topK) {
        this(left.getTraitSet().replace(EnumerableConvention.INSTANCE).replace(RelCollations.EMPTY),
                left, right, filterCondition, scores, orderBy, scoreFilters, topK);
    }

    private SqlrecEnumerableTextLookupJoin(
            RelTraitSet traits, RelNode left, RelNode right, RexNode filterCondition,
            List<RexCall> scores, List<RelFieldCollation> orderBy, List<RexCall> scoreFilters, int topK) {
        super(left.getCluster(), traits, left, right);
        this.filterCondition = filterCondition;
        this.scores = List.copyOf(scores);
        this.orderBy = List.copyOf(orderBy);
        this.scoreFilters = List.copyOf(scoreFilters);
        this.topK = topK;
    }

    @Override
    public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
        return new SqlrecEnumerableTextLookupJoin(traits, inputs.get(0), inputs.get(1),
                filterCondition, scores, orderBy, scoreFilters, topK);
    }

    @Override
    protected RelDataType deriveRowType() {
        var fields = getCluster().getTypeFactory().builder()
                .addAll(left.getRowType().getFieldList())
                .addAll(right.getRowType().getFieldList());
        for (int i = 0; i < scores.size(); i++) fields.add("$text_score" + i, SqlTypeName.DOUBLE);
        return fields.build();
    }

    @Override
    public RelWriter explainTerms(RelWriter writer) {
        return super.explainTerms(writer).item("filter", filterCondition)
                .item("scores", scores).item("orderBy", orderBy)
                .itemIf("scoreFilters", scoreFilters, !scoreFilters.isEmpty())
                .item("topKPerLeftRow", topK);
    }

    @Override
    public RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq) {
        return planner.getCostFactory().makeZeroCost();
    }

    @Override
    public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
        var table = NodeUtils.getScanTable(right).unwrap(TextSearchable.class);
        var block = new BlockBuilder();
        var input = implementor.visitChild(this, 0, (EnumerableRel) left, Prefer.ARRAY);
        var lookup = Expressions.call(TextJoinExecutor.class, "execute",
                block.append("left", input.block), implementor.stash(table, TextSearchable.class),
                Expressions.constant(left.getRowType().getFieldCount()),
                implementor.stash(filterCondition, RexNode.class),
                implementor.stash(scores, List.class),
                implementor.stash(orderBy, List.class),
                implementor.stash(scoreFilters, List.class),
                Expressions.constant(topK),
                implementor.getRootExpression());
        block.add(Expressions.return_(null, lookup));
        var type = PhysTypeImpl.of(implementor.getTypeFactory(), getRowType(), pref.preferArray());
        return implementor.result(type, block.toBlock());
    }
}
