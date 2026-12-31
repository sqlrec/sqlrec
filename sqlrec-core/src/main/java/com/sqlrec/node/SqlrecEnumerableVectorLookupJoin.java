package com.sqlrec.node;

import com.sqlrec.common.schema.VectorSearchRequest.VectorSearchMetric;
import com.sqlrec.common.schema.VectorSearchable;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.VectorJoinExecutor;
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
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;

import java.util.List;

/**
 * A two-input lookup join. The left input is enumerated, while the right table is
 * queried through {@link VectorSearchable} for every eligible left row.
 */
public final class SqlrecEnumerableVectorLookupJoin extends BiRel implements EnumerableRel {
    private final RexNode pushedFilter;
    private final int leftEmbeddingIndex;
    private final String rightEmbeddingField;
    private final int topKPerLeftRow;
    private final VectorSearchMetric metric;
    private final RelDataType scoreType;
    private final List<RexCall> scoreFilters;

    public SqlrecEnumerableVectorLookupJoin(
            RelNode left, RelNode right, RexNode pushedFilter, int leftEmbeddingIndex,
            String rightEmbeddingField, int topKPerLeftRow, VectorSearchMetric metric,
            RelDataType scoreType, List<RexCall> scoreFilters) {
        this(left.getTraitSet().replace(EnumerableConvention.INSTANCE).replace(RelCollations.EMPTY),
                left, right, pushedFilter, leftEmbeddingIndex, rightEmbeddingField,
                topKPerLeftRow, metric, scoreType, scoreFilters);
    }

    private SqlrecEnumerableVectorLookupJoin(
            RelTraitSet traits, RelNode left, RelNode right, RexNode pushedFilter, int leftEmbeddingIndex,
            String rightEmbeddingField, int topKPerLeftRow, VectorSearchMetric metric,
            RelDataType scoreType, List<RexCall> scoreFilters) {
        super(left.getCluster(), traits, left, right);
        this.pushedFilter = pushedFilter;
        this.leftEmbeddingIndex = leftEmbeddingIndex;
        this.rightEmbeddingField = rightEmbeddingField;
        this.topKPerLeftRow = topKPerLeftRow;
        this.metric = metric;
        this.scoreType = scoreType;
        this.scoreFilters = List.copyOf(scoreFilters);
    }

    @Override
    public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
        if (inputs.size() != 2) {
            throw new IllegalArgumentException("Vector lookup join requires exactly two inputs");
        }
        return new SqlrecEnumerableVectorLookupJoin(traits, inputs.get(0), inputs.get(1),
                pushedFilter, leftEmbeddingIndex, rightEmbeddingField, topKPerLeftRow, metric, scoreType, scoreFilters);
    }

    @Override
    protected RelDataType deriveRowType() {
        return getCluster().getTypeFactory().builder()
                .addAll(left.getRowType().getFieldList())
                .addAll(right.getRowType().getFieldList())
                .add("$vector_score", scoreType)
                .build();
    }

    @Override
    public RelWriter explainTerms(RelWriter writer) {
        return super.explainTerms(writer)
                .itemIf("pushedFilter", pushedFilter, pushedFilter != null)
                .item("leftEmbeddingIndex", leftEmbeddingIndex)
                .item("rightEmbeddingField", rightEmbeddingField)
                .itemIf("topKPerLeftRow", topKPerLeftRow, topKPerLeftRow > 0)
                .itemIf("metric", metric, metric != VectorSearchMetric.INDEX_DEFAULT)
                .itemIf("scoreFilters", scoreFilters, !scoreFilters.isEmpty());
    }

    @Override
    public RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq) {
        // The zero cost is intentional: the planner cannot estimate remote ANN
        // lookup cost, and SQLRec must prefer this specialized implementation.
        return planner.getCostFactory().makeZeroCost();
    }

    @Override
    public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
        var table = NodeUtils.getScanTable(right).unwrap(VectorSearchable.class);
        var block = new BlockBuilder();
        var input = implementor.visitChild(this, 0, (EnumerableRel) left, Prefer.ARRAY);
        var lookup = Expressions.call(VectorJoinExecutor.class, "execute",
                block.append("left", input.block), implementor.stash(table, VectorSearchable.class),
                Expressions.constant(left.getRowType().getFieldCount()),
                implementor.stash(pushedFilter, RexNode.class),
                Expressions.constant(leftEmbeddingIndex),
                Expressions.constant(rightEmbeddingField),
                Expressions.constant(metric),
                implementor.stash(scoreFilters, List.class),
                Expressions.constant(topKPerLeftRow),
                implementor.getRootExpression());
        block.add(Expressions.return_(null, lookup));
        var type = PhysTypeImpl.of(implementor.getTypeFactory(), getRowType(), pref.preferArray());
        return implementor.result(type, block.toBlock());
    }
}
