package com.sqlrec.node;

import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.utils.KvJoinUtils;
import com.sqlrec.utils.NodeUtils;
import org.apache.calcite.adapter.enumerable.*;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.*;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexNode;

import java.util.Set;

public class SqlrecEnumerableKvJoin extends EnumerableNestedLoopJoin {

    protected SqlrecEnumerableKvJoin(
            RelOptCluster cluster,
            RelTraitSet traits,
            RelNode left,
            RelNode right,
            RexNode condition,
            Set<CorrelationId> variablesSet,
            JoinRelType joinType
    ) {
        super(cluster, traits, left, right, condition, variablesSet, joinType);
    }

    public static SqlrecEnumerableKvJoin create(
            RelNode left,
            RelNode right,
            RexNode condition,
            Set<CorrelationId> variablesSet,
            JoinRelType joinType
    ) {
        return new SqlrecEnumerableKvJoin(
                left.getCluster(),
                left.getTraitSet(),
                left,
                right,
                condition,
                variablesSet,
                joinType
        );
    }

    @Override
    public SqlrecEnumerableKvJoin copy(RelTraitSet traitSet,
                                       RexNode condition, RelNode left, RelNode right, JoinRelType joinType,
                                       boolean semiJoinDone) {
        return new SqlrecEnumerableKvJoin(getCluster(), traitSet, left, right,
                condition, variablesSet, joinType);
    }

    @Override
    public RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq) {
        // This zero cost is intentional. The planner cannot see the remote
        // connector cost, and SQLRec must prefer this specialized implementation.
        return planner.getCostFactory().makeZeroCost();
    }

    @Override
    public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
        RelOptTable rightTable = NodeUtils.getScanTable(right);
        SqlRecKvTable kvTable = rightTable == null ? null : rightTable.unwrap(SqlRecKvTable.class);
        // Key lookups cannot discover unmatched right rows. Use Calcite's general
        // join implementation for every join type other than INNER and LEFT.
        if ((joinType != JoinRelType.INNER && joinType != JoinRelType.LEFT) || kvTable == null) {
            return super.implement(implementor, pref);
        }
        int leftFieldCount = left.getRowType().getFieldCount();
        int rightJoinKey = NodeUtils.getJoinKeyColIndex(condition).getValue() - leftFieldCount;
        // A primary-key-only scan drops non-key filters. Let Calcite evaluate the join condition.
        if (kvTable.onlyFilterByPrimaryKey() && rightJoinKey != kvTable.getPrimaryKeyIndex()) {
            return super.implement(implementor, pref);
        }

        Expression rightExpression = NodeUtils.tableExpression(rightTable, SqlRecKvTable.class);

        final BlockBuilder builder = new BlockBuilder();
        final Result leftResult =
                implementor.visitChild(this, 0, (EnumerableRel) left, pref);
        Expression leftExpression =
                builder.append("left", leftResult.block);

        final Expression stashedCondition = implementor.stash(condition, RexNode.class);

        final PhysType physType =
                PhysTypeImpl.of(implementor.getTypeFactory(),
                        getRowType(),
                        pref.preferArray());

        return implementor.result(
                physType,
                builder.append(
                        Expressions.call(
                                KvJoinUtils.class,
                                "kvJoin",
                                leftExpression,
                                rightExpression,
                                stashedCondition,
                                Expressions.constant(leftFieldCount),
                                Expressions.constant(joinType),
                                implementor.getRootExpression()
                        )
                ).toBlock()
        );
    }
}
