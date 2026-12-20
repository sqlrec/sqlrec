package com.sqlrec.rules;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.Test;

class InMemoryJoinPlanTest {
    @Test
    void inMemoryTablesUseEnumerableMergeJoin() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("t3", new InputTable());
        database.add("t4", new InputTable());
        new SqlTestCase("select * from t3 join t3 as t on t3.id = t.id", null, """
                LogicalProject(ID=[$0], NAME=[$1], ID0=[$2], NAME0=[$3])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[default, t3]])
                    LogicalTableScan(table=[[default, t3]])""", """
                EnumerableMergeJoin(condition=[=($0, $2)], joinType=[inner])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[default, t3]])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[default, t3]])""", null).test(schema);

        new SqlTestCase("select * from t3 join t4 on t3.id = t4.id", null, """
                LogicalProject(ID=[$0], NAME=[$1], ID0=[$2], NAME0=[$3])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[default, t3]])
                    LogicalTableScan(table=[[default, t4]])""", """
                EnumerableMergeJoin(condition=[=($0, $2)], joinType=[inner])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[default, t3]])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[default, t4]])""", null).test(schema);
    }

    private static final class InputTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(new Object[][]{
                    {1, "Alice"},
                    {2, "Bob"},
                    {3, "Charlie"}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return typeFactory.builder()
                    .add("ID", SqlTypeName.INTEGER)
                    .add("NAME", SqlTypeName.VARCHAR, 20)
                    .build();
        }
    }
}
