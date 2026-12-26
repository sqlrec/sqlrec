package com.sqlrec.runtime;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SqlFunctionBindableStructureTest {
    @Test
    void constructorDetachesCallerOwnedLists() throws Exception {
        List<RelDataTypeField> fields = new ArrayList<>(DataTypeUtils.getStringTypeField("value"));
        List<InputTable> inputs = new ArrayList<>(List.of(new InputTable("input", fields)));
        List<BindableInterface> nodes = new ArrayList<>(List.of(new ReturnBindable()));
        SqlFunctionBindable function = new SqlFunctionBindable("example", inputs, nodes, fields);

        inputs.clear();
        nodes.clear();
        fields.clear();

        assertEquals("example", function.getName());
        assertEquals(1, function.getBindableList().size());
        assertEquals(1, function.getInputTables().size());
        assertEquals(1, function.getInputTables().getFirst().fields().size());
        assertEquals(1, function.getReturnDataFields().size());
    }

    @Test
    void repeatedCallsReuseCompiledParallelizability() throws Exception {
        for (boolean parallelizable : List.of(true, false)) {
            var statement = mock(BindableInterface.class);
            when(statement.isParallelizable()).thenReturn(parallelizable);
            var function = new SqlFunctionBindable("leaf", List.of(), List.of(statement, new ReturnBindable()), null);
            clearInvocations(statement);

            for (int i = 0; i < 3; i++) {
                function = new SqlFunctionBindable("caller" + i, List.of(), List.of(
                        new CallSqlFunctionBindable(List.of(), function),
                        new CallSqlFunctionBindable(List.of(), function),
                        new ReturnBindable()), null);
            }

            assertEquals(parallelizable, function.isParallelizable());
            verify(statement, never()).isParallelizable();
        }
    }

    @Test
    void functionExposesExternalTablesAndCallAddsActualInputs() throws Exception {
        var fields = DataTypeUtils.getStringTypeField("id");
        var statement = mock(BindableInterface.class);
        when(statement.getReadTables()).thenReturn(Set.of("INPUT", "catalog.items"));
        when(statement.getWriteTables()).thenReturn(Set.of("input", "audit"));
        var function = new SqlFunctionBindable("child", List.of(new InputTable("input", fields)),
                List.of(statement, new ReturnBindable("input", fields)), fields);

        assertEquals(Set.of("catalog.items"), function.getReadTables());
        assertEquals(Set.of("audit"), function.getWriteTables());
        var arguments = new ArrayList<>(List.of("Source"));
        var call = new CallSqlFunctionBindable(arguments, function);
        arguments.clear();
        assertEquals(Set.of("source", "catalog.items"), call.getReadTables());
        assertEquals(Set.of("audit"), call.getWriteTables());
    }

    @Test
    void structureAndDerivedCollectionsCannotBeChanged() throws Exception {
        Set<String> reads = new HashSet<>(Set.of("external_table"));
        BindableInterface source = mock(BindableInterface.class);
        when(source.getReadTables()).thenReturn(reads);
        when(source.getWriteTables()).thenReturn(Set.of("output_table"));
        when(source.isParallelizable()).thenReturn(true);
        SqlFunctionBindable child = new SqlFunctionBindable("child", List.of(), List.of(new ReturnBindable()), null);
        when(source.directCallees()).thenReturn(List.of(child));
        List<RelDataTypeField> fields = DataTypeUtils.getStringTypeField("value");
        SqlFunctionBindable function = new SqlFunctionBindable("parent", List.of(new InputTable("input", fields)),
                List.of(source, new ReturnBindable()), fields);
        reads.clear();

        assertEquals(Set.of("external_table"), function.getReadTables());
        assertEquals(Set.of(0), function.getBindableDependency().get(1));
        assertThrows(UnsupportedOperationException.class, () -> function.getBindableList().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getInputTables().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getInputTables().getFirst().fields().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getReturnDataFields().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getReadTables().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getWriteTables().clear());
        assertThrows(UnsupportedOperationException.class, () -> function.getBindableDependency().put(2, Set.of()));
        assertThrows(UnsupportedOperationException.class, () -> function.getBindableDependency().get(1).clear());
        assertThrows(UnsupportedOperationException.class, () -> function.dependencyPaths().clear());
    }
}
