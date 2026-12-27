package com.sqlrec.runtime;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.utils.NodeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.runtime.Bindable;

import java.util.List;
import java.util.Map;
import java.util.Set;

public class CalciteBindable extends BindableInterface {
    private final Map<String, Object> parameters;
    private final Bindable<Object[]> bindable;
    private final List<RelDataTypeField> outputFields;
    private final boolean simpleUnion;
    private final NodeUtils.TableAccess tables;

    private final String logicalPlan;
    private final String physicalPlan;
    private final String javaExpression;

    public CalciteBindable(
            Map<String, Object> parameters,
            Bindable<Object[]> bindable,
            RelNode bestExp,
            List<RelDataTypeField> outputFields,
            String logicalPlan,
            String physicalPlan,
            String javaExpression
    ) {
        this.parameters = parameters;
        this.bindable = bindable;
        this.outputFields = DataTypeUtils.runtimeFields(outputFields);
        this.simpleUnion = NodeUtils.isSimpleUnion(bestExp);
        this.tables = NodeUtils.tableAccess(bestExp);
        this.logicalPlan = logicalPlan;
        this.physicalPlan = physicalPlan;
        this.javaExpression = javaExpression;
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        Enumerable<?> rawData = bindable.bind(new SqlRecDataContextImpl(parameters, context));
        return Linq4j.asEnumerable(RowTransformUtils.materializeArrayRows(rawData));
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return outputFields;
    }

    @Override
    public boolean isParallelizable() {
        return true;
    }

    @Override
    public Set<String> getReadTables() {
        return tables.reads();
    }

    @Override
    public Set<String> getWriteTables() {
        return tables.writes();
    }

    @Override
    public boolean isUnionSql() {
        return simpleUnion;
    }

    public String getLogicalPlan() {
        return logicalPlan;
    }

    public String getPhysicalPlan() {
        return physicalPlan;
    }

    public String getJavaExpression() {
        return javaExpression;
    }
}
