package com.sqlrec.runtime;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SqlFunctionBindableStructureTest {
    @Test
    void constructorDetachesCallerOwnedLists() throws Exception {
        List<RelDataTypeField> fields = new ArrayList<>(DataTypeUtils.getStringTypeField("value"));
        List<InputTable> inputs = new ArrayList<>(List.of(new InputTable("input", fields)));
        List<BindableInterface> nodes = new ArrayList<>(List.of(new ReturnBindable((BindableInterface) null)));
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
    void structureAndDerivedCollectionsCannotBeChanged() throws Exception {
        Set<String> reads = new HashSet<>(Set.of("external_table"));
        BindableInterface source = mock(BindableInterface.class);
        when(source.getReadTables()).thenReturn(reads);
        when(source.getWriteTables()).thenReturn(Set.of("output_table"));
        when(source.isParallelizable()).thenReturn(true);
        when(source.getDependencySqlFuncName()).thenReturn(Set.of("child"));
        when(source.getAllDependSqlFunctionMap()).thenReturn(Map.of("leaf", "leaf"));
        List<RelDataTypeField> fields = DataTypeUtils.getStringTypeField("value");
        SqlFunctionBindable function = new SqlFunctionBindable("parent", List.of(new InputTable("input", fields)),
                List.of(source, new ReturnBindable((BindableInterface) null)), fields);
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
        assertThrows(UnsupportedOperationException.class, () -> function.getAllDependSqlFunctionMap().clear());
    }
}
