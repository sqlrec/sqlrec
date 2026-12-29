package com.sqlrec.udf;

import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.enumerable.EnumUtils;
import org.apache.calcite.adapter.enumerable.ReflectiveCallNotNullImplementor;
import org.apache.calcite.adapter.enumerable.RexToLixTranslator;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.rex.RexCall;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

public class SqlRecCallNotNullImplementor extends ReflectiveCallNotNullImplementor {
    public SqlRecCallNotNullImplementor(Method method) {
        super(method);
    }

    @Override
    public Expression implement(RexToLixTranslator translator,
                                RexCall call, List<Expression> translatedOperands) {
        Class<?>[] paramTypes = method.getParameterTypes();
        List<Expression> operandList = new ArrayList<>();

        int inputIndex = 0;
        for (int i = 0; i < paramTypes.length; i++) {
            Class<?> paramType = paramTypes[i];
            if (method.isVarArgs() && i == paramTypes.length - 1) {
                Class<?> component = paramType.getComponentType();
                var elements = translatedOperands.subList(inputIndex, translatedOperands.size())
                        .stream().map(value -> convertArgument(value, component)).toList();
                operandList.add(Expressions.newArrayInit(component, elements));
            } else if (paramType.equals(DataContext.class)) {
                operandList.add(DataContext.ROOT);
            } else {
                if (inputIndex >= translatedOperands.size()) {
                    throw new IllegalArgumentException("Not enough operands for method " + method.getName());
                }
                Expression operand = translatedOperands.get(inputIndex++);
                operandList.add(method.isVarArgs() ? convertArgument(operand, paramType) : operand);
            }
        }

        if (!method.isVarArgs() && operandList.size() > translatedOperands.size()) {
            return Expressions.call(method, operandList);
        }
        return super.implement(translator, call, operandList);
    }

    private static Expression convertArgument(Expression value, Class<?> type) {
        return type == Object.class ? Expressions.box(value) : EnumUtils.convert(value, type);
    }
}
