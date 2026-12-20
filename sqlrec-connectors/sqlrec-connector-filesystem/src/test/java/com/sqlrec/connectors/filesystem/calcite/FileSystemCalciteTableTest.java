package com.sqlrec.connectors.filesystem.calcite;

import com.sqlrec.common.schema.SqlRecCollection;
import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.connectors.filesystem.config.FileSystemConfig;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FileSystemCalciteTableTest {

    private FileSystemConfig config;
    private FileSystemCalciteTable table;

    @BeforeEach
    void setUp() {
        config = new FileSystemConfig();
        config.path = null;
        config.format = "csv";
        config.fieldSchemas = Arrays.asList(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER")
        );
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;

        table = new FileSystemCalciteTable(config);
    }

    @Test
    void testGetRowType() {
        RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        RelDataType rowType = table.getRowType(typeFactory);

        assertEquals(3, rowType.getFieldCount());
        assertEquals("id", rowType.getFieldNames().get(0));
        assertEquals("name", rowType.getFieldNames().get(1));
        assertEquals("age", rowType.getFieldNames().get(2));
    }

    @Test
    void testGetPrimaryKeyIndex() {
        assertEquals(0, table.getPrimaryKeyIndex());
    }

    @Test
    void testGetModifiableCollection() {
        assertNotNull(table.getModifiableCollection());
        assertTrue(table.getModifiableCollection() instanceof FileSystemCalciteTable.FileSystemCollection);
    }

    @Test
    void testScanEmptyTable() {
        List<Object[]> rows = table.scanImpl(Arrays.asList()).toList();
        assertTrue(rows.isEmpty());
    }

    @Test
    void testScanByNonPrimaryKeyEqualityFilter() {
        table.getModifiableCollection().add(new Object[]{1, "alice", 20});
        table.getModifiableCollection().add(new Object[]{2, "bob", 25});

        SqlTypeFactoryImpl typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        RelDataType rowType = table.getRowType(typeFactory);
        RexBuilder rexBuilder = new RexBuilder(typeFactory);
        RexNode filter = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                rexBuilder.makeInputRef(rowType.getFieldList().get(1).getType(), 1),
                rexBuilder.makeLiteral("alice")
        );

        List<Object[]> rows = table.scanImpl(List.of(filter)).toList();
        assertEquals(1, rows.size());
        assertEquals("alice", rows.get(0)[1]);
    }

    @Test
    void testPrimaryKeyFilterReturnsAllRows() {
        table.getModifiableCollection().add(new Object[]{1, "alice", 20});
        table.getModifiableCollection().add(new Object[]{1, "bob", 25});

        SqlTypeFactoryImpl typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        RelDataType rowType = table.getRowType(typeFactory);
        RexBuilder rexBuilder = new RexBuilder(typeFactory);
        RexNode filter = rexBuilder.makeCall(
                SqlStdOperatorTable.EQUALS,
                rexBuilder.makeInputRef(rowType.getFieldList().get(0).getType(), 0),
                rexBuilder.makeExactLiteral(java.math.BigDecimal.ONE)
        );

        List<Object[]> rows = table.scan(null, List.of(filter)).toList();
        assertEquals(2, rows.size());
    }

    @Test
    void jsonPrimaryKeyLookupMatchesNumericAndStringValues(@TempDir Path directory) throws IOException {
        Path file = directory.resolve("items.json");
        Files.writeString(file, "[{\"id\":1,\"name\":\"alice\"},{\"id\":\"1\",\"name\":\"bob\"},"
                + "{\"id\":2,\"name\":\"other\"}]");
        config.path = file.toString();
        config.format = "json";
        config.fieldSchemas = List.of(new FieldSchema("id", "BIGINT NOT NULL"),
                new FieldSchema("name", "VARCHAR(16)"));
        table = new FileSystemCalciteTable(config);
        SqlTypeFactoryImpl typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        RelDataType rowType = table.getRowType(typeFactory);
        RexBuilder rexBuilder = new RexBuilder(typeFactory);
        RexNode filter = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                rexBuilder.makeInputRef(rowType.getFieldList().get(0).getType(), 0),
                rexBuilder.makeExactLiteral(BigDecimal.ONE));

        List<Object[]> rows = table.scan(null, List.of(filter)).toList();

        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{1L, "bob"}, rows.get(0));
        assertArrayEquals(new Object[]{1L, "alice"}, rows.get(1));
        assertEquals(3, table.scan(null, List.of()).count());
    }

    @Test
    void testCollectionUpdateCountsOnlyRowsActuallyReplaced() {
        table.getModifiableCollection().add(new Object[]{1, "alice", 20});
        FileSystemCalciteTable.FileSystemCollection update =
                (FileSystemCalciteTable.FileSystemCollection) table.getModifiableCollection();

        assertTrue(update.replaceAll(
                List.of(new Object[]{1, "alice", 20}, new Object[]{1, "missing", 30}),
                List.of(new Object[]{1, "alice", 21}, new Object[]{1, "missing", 31}), List.of(2)));
        assertEquals(1, update.size());
        List<Object[]> rows = table.getByPrimaryKeyImpl(java.util.Set.of(1)).get(1);
        assertEquals(1, rows.size());
        assertArrayEquals(new Object[]{1, "alice", 21}, rows.get(0));
    }

    @Test
    @SilenceLoggers(SqlRecCollection.class)
    void testCollectionBatchWriteRejectsInvalidRowAtomically() {
        Collection<Object[]> collection = table.getModifiableCollection();
        assertThrows(IllegalArgumentException.class, () -> collection.addAll(List.of(
                new Object[]{1, "alice", 20}, new Object[]{null, "invalid", 25})));
        assertTrue(table.scanImpl(List.of()).toList().isEmpty());

        assertTrue(collection.addAll(List.of(
                new Object[]{1, "alice", 20}, new Object[]{1, "bob", 25})));
        assertThrows(IllegalArgumentException.class, () -> collection.removeAll(List.of(
                new Object[]{1, "alice", 20}, new Object[]{1, "invalid"})));
        assertEquals(2, table.scanImpl(List.of()).toList().size());
    }
}
