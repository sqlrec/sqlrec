package com.sqlrec.utils;

import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.schema.FilterableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.SqlNode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class NodeUtilsTest {

    @Test
    void hasUnionRootFollowsSingleInputNodes() {
        Union union = mock(Union.class);
        RelNode project = mock(RelNode.class);
        RelNode sort = mock(RelNode.class);
        when(project.getInputs()).thenReturn(List.of(union));
        when(sort.getInputs()).thenReturn(List.of(project));

        assertTrue(NodeUtils.hasUnionRoot(union));
        assertTrue(NodeUtils.hasUnionRoot(sort));
    }

    @Test
    void hasUnionRootIgnoresUnionInJoinBranch() {
        RelNode join = mock(RelNode.class);
        Union union = mock(Union.class);
        RelNode scan = mock(RelNode.class);
        when(join.getInputs()).thenReturn(List.of(union, scan));

        assertFalse(NodeUtils.hasUnionRoot(join));
    }

    @Test
    void hasUnionRootReturnsFalseForNullOrLeaf() {
        assertFalse(NodeUtils.hasUnionRoot(null));
        assertFalse(NodeUtils.hasUnionRoot(mock(RelNode.class)));
    }

    @Test
    public void testGetTableFromSqlNodeWithNull() {
        List<String> result = NodeUtils.getTableFromSqlNode(null);
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testGetTableFromSqlNodeWithSelect() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse("select * from my_table");
        List<String> result = NodeUtils.getTableFromSqlNode(sqlNode);
        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals("my_table", result.get(0));
    }

    @Test
    public void testGetTableFromSqlNodeWithJoin() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse("select * from t1 join t2 on t1.id = t2.id");
        List<String> result = NodeUtils.getTableFromSqlNode(sqlNode);
        assertNotNull(result);
        assertEquals(2, result.size());
        assertTrue(result.contains("t1"));
        assertTrue(result.contains("t2"));
    }

    @Test
    public void testGetTableFromSqlNodeWithAliases() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse(
                "select * from My_Table as mt join Other_Table as ot on mt.id = ot.id"
        );

        List<String> result = NodeUtils.getTableFromSqlNode(sqlNode);

        assertEquals(2, result.size());
        assertTrue(result.contains("my_table"));
        assertTrue(result.contains("other_table"));
        assertFalse(result.contains("mt"));
        assertFalse(result.contains("ot"));
    }

    @Test
    public void testGetTableFromSqlNodeWithAliasedSubquery() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse(
                "select * from (select * from Nested_Table) as nested_alias"
        );

        List<String> result = NodeUtils.getTableFromSqlNode(sqlNode);

        assertEquals(List.of("nested_table"), result);
    }

    @Test
    public void testGetTableFromSqlNodeNormalizesQualifiedName() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse("select * from My_Db.My_Table as mt");

        assertEquals(List.of("my_db.my_table"), NodeUtils.getTableFromSqlNode(sqlNode));
    }

    @Test
    public void testGetTableFromSqlNodeWithInsert() throws Exception {
        SqlNode sqlNode = SqlRecSqlParser.parse("insert into target_table select * from source_table");
        List<String> result = NodeUtils.getTableFromSqlNode(sqlNode);
        assertNotNull(result);
        assertEquals(2, result.size());
        assertTrue(result.contains("target_table"));
        assertTrue(result.contains("source_table"));
    }

    @Test
    public void testGetScanTableWithNull() {
        var result = NodeUtils.getScanTable(null);
        assertNull(result);
    }

    @Test
    public void testGetScanKVTableWithNull() {
        var result = NodeUtils.getScanKVTable(null);
        assertNull(result);
    }

    @Test
    public void testGetScanCacheTableWithNull() {
        var result = NodeUtils.getScanCacheTable(null);
        assertNull(result);
    }

    @Test
    public void testIsScanKVTableWithNull() {
        boolean result = NodeUtils.isScanKVTable(null);
        assertFalse(result);
    }

    @Test
    void tableExpressionRejectsNonCalciteCatalogReader() {
        RelOptTable table = mock(RelOptTable.class);
        when(table.getQualifiedName()).thenReturn(List.of("warehouse", "items"));
        when(table.getRelOptSchema()).thenReturn(mock(RelOptSchema.class));

        var error = assertThrows(IllegalArgumentException.class,
                () -> NodeUtils.tableExpression(table, FilterableTable.class));

        assertEquals("Table [warehouse, items] requires a CalciteCatalogReader", error.getMessage());
    }

    @Test
    void tableExpressionReportsMissingQualifiedTable() {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("warehouse", new AbstractSchema());
        RelOptTable table = mock(RelOptTable.class);
        when(table.getQualifiedName()).thenReturn(List.of("warehouse", "missing"));
        when(table.getRelOptSchema()).thenReturn(NormalSqlCompiler.getCatalogReader(schema, "warehouse"));

        var error = assertThrows(IllegalArgumentException.class,
                () -> NodeUtils.tableExpression(table, FilterableTable.class));

        assertEquals("Table not found: [warehouse, missing]", error.getMessage());
    }
}
