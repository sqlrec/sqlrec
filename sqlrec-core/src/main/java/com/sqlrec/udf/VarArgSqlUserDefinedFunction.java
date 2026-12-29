package com.sqlrec.udf;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlOperandCountRange;
import org.apache.calcite.sql.type.SqlOperandCountRanges;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import java.util.List;
import java.util.stream.Collectors;

/** SQL exposes a Java varargs parameter as zero or more arguments of its component type. */
public final class VarArgSqlUserDefinedFunction extends SqlUserDefinedFunction {
    private final List<RelDataType> types;

    public VarArgSqlUserDefinedFunction(SqlUserDefinedFunction function, RelDataTypeFactory factory) {
        this(function, function.getOperandTypeChecker().paramTypes(factory));
    }

    private VarArgSqlUserDefinedFunction(SqlUserDefinedFunction function, List<RelDataType> types) {
        // Calcite's reflected operand metadata describes a fixed arity. Reuse its SQL
        // types, but infer each actual operand separately (including untyped NULLs).
        super(function.getNameAsId(), function.getKind(), function.getReturnTypeInference(),
                (binding, result, operands) -> {
                    for (int i = 0; i < operands.length; i++) {
                        operands[i] = typeAt(types, i);
                    }
                }, null, function.getFunction());
        this.types = types;
    }

    private static RelDataType typeAt(List<RelDataType> types, int index) {
        return types.get(Math.min(index, types.size() - 1));
    }

    @Override
    public boolean isDeterministic() {
        return ((SqlRecScalarFunctionImpl) getFunction()).isDeterministic();
    }

    @Override
    public SqlOperandCountRange getOperandCountRange() {
        return SqlOperandCountRanges.from(types.size() - 1);
    }

    @Override
    public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
        for (int i = 0; i < binding.getOperandCount(); i++) {
            RelDataType expected = typeAt(types, i);
            RelDataType actual = binding.getOperandType(i);
            // Java String accepts Unicode literals regardless of Calcite's SQL charset.
            if (SqlTypeUtil.isCharacter(expected) && SqlTypeUtil.isCharacter(actual)) continue;
            if (!SqlTypeUtil.canAssignFrom(expected, actual)) {
                if (throwOnFailure) throw binding.newValidationSignatureError();
                return false;
            }
        }
        return true;
    }

    @Override
    public String getAllowedSignatures(String name) {
        return types.stream().map(t -> t.getSqlTypeName().name())
                .collect(Collectors.joining(", ", name + "(", "...)"));
    }
}
