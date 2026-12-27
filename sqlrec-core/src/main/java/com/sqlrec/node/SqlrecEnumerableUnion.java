package com.sqlrec.node;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.MergeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import org.apache.calcite.adapter.enumerable.*;
import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.linq4j.function.EqualityComparer;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.util.BuiltInMethod;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

public class SqlrecEnumerableUnion extends EnumerableUnion {
    private static final Method MERGE_METHOD = getMergeMethod(
            "snakeMerge", Iterable[].class);
    private static final Method DISTINCT_MERGE_METHOD = getMergeMethod(
            "snakeMergeDistinct", EqualityComparer.class, Iterable[].class);

    public SqlrecEnumerableUnion(RelOptCluster cluster, RelTraitSet traitSet,
                                 List<RelNode> inputs, boolean all) {
        super(cluster, traitSet, inputs, all);
    }

    @Override
    public SqlrecEnumerableUnion copy(RelTraitSet traitSet, List<RelNode> inputs, boolean all) {
        return new SqlrecEnumerableUnion(getCluster(), traitSet, inputs, all);
    }

    @Override
    public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
        final BlockBuilder builder = new BlockBuilder();
        List<Expression> inputExps = new ArrayList<>();
        PhysType output = PhysTypeImpl.of(implementor.getTypeFactory(), getRowType(), pref.preferArray());
        for (Ord<RelNode> ord : Ord.zip(inputs)) {
            EnumerableRel input = (EnumerableRel) ord.e;
            final Result result = implementor.visitChild(this, ord.i, input, pref);
            Expression rows = builder.append("child" + ord.i, result.block);
            inputExps.add(alignInput(implementor, rows, result.physType, output));
        }

        Expression unionExp;
        if (all) {
            unionExp = Expressions.call(MERGE_METHOD, inputExps);
        } else {
            Expression comparer = output.comparer();
            List<Expression> arguments = new ArrayList<>();
            arguments.add(comparer == null
                    ? Expressions.constant(null, EqualityComparer.class)
                    : comparer);
            arguments.addAll(inputExps);
            unionExp = Expressions.call(DISTINCT_MERGE_METHOD, arguments);
        }

        builder.add(Expressions.call(BuiltInMethod.AS_ENUMERABLE2.method, unionExp));
        return implementor.result(output, builder.toBlock());
    }

    /** Compare types once per branch and convert values before merging or deduplicating. */
    private static Expression alignInput(EnumerableRelImplementor implementor, Expression rows,
                                         PhysType input, PhysType output) {
        var row = Expressions.parameter(input.getJavaRowType(), "row");
        List<Expression> values = new ArrayList<>();
        boolean changed = input.getFormat() != output.getFormat();
        for (var field : output.getRowType().getFieldList()) {
            int i = field.getIndex();
            var source = input.getRowType().getFieldList().get(i).getType();
            if (DataTypeUtils.sameValueType(source, field.getType())) {
                values.add(input.fieldReference(row, i, output.getJavaFieldType(i)));
                continue;
            }
            changed = true;
            Expression value = input.fieldReference(row, i, Object.class);
            Expression converted = Expressions.call(RowTransformUtils.class, "convertValue",
                    Expressions.box(value), implementor.stash(field.getType(), RelDataType.class));
            values.add(EnumUtils.convert(converted, output.getJavaFieldType(i)));
        }
        if (!changed) {
            return rows;
        }
        return Expressions.call(rows, BuiltInMethod.SELECT.method,
                Expressions.lambda(Function1.class, output.record(values), row));
    }

    private static Method getMergeMethod(String name, Class<?>... parameterTypes) {
        try {
            return MergeUtils.class.getMethod(name, parameterTypes);
        } catch (NoSuchMethodException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
