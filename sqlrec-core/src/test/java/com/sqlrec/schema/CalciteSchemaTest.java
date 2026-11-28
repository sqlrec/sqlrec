package com.sqlrec.schema;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelProtoDataType;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.LongSchemaVersion;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CalciteSchemaTest {
    @AfterEach
    public void tearDown() {
        CalciteSchemaFactory.setGlobalSchema(null);
    }

    @Test
    public void testConcurrentCalciteSchemaLookup() {
        CalciteSchema schema = ConcurrentCalciteSchema.createRootSchema();
        MyTable table = new MyTable("MixedCase", new Object[][]{{1, "Alice"}});

        schema.add("MixedCase", table);

        assertSame(table, schema.getTable("MixedCase", true).getTable());
        assertNull(schema.getTable("mixedcase", true));
        assertSame(table, schema.getTable("mixedcase", false).getTable());
        assertTrue(schema.getTableNames().contains("MixedCase"));

        CalciteSchema child = schema.add("MyDatabase", new AbstractSchema());
        assertSame(child, schema.getSubSchema("mydatabase", false));
        assertNull(schema.getSubSchema("mydatabase", true));
    }

    @Test
    void removingAnExplicitTableRevealsTheCatalogTableAgain() {
        var root = ConcurrentCalciteSchema.createRootSchema();
        var catalogTable = new MyTable("Items", new Object[][]{{1, "catalog"}});
        var catalog = root.add("Catalog", new AbstractSchema() {
            @Override
            protected Map<String, Schema> getSubSchemaMap() {
                return Map.of("Inventory", new AbstractSchema() {
                    @Override
                    protected Map<String, Table> getTableMap() {
                        return Map.of("Items", catalogTable);
                    }
                });
            }
        });
        var inventory = catalog.getSubSchema("inventory", false);
        assertSame(inventory, catalog.getSubSchemaMap().get("Inventory"));
        assertNull(inventory.getTable("items", true));
        assertSame(catalogTable, inventory.getTable("items", false).getTable());

        var cachedTable = new MyTable("Items", new Object[][]{{2, "cached"}});
        inventory.add("Items", cachedTable);
        assertSame(cachedTable, inventory.getTable("items", false).getTable());
        assertEquals(List.of("Items"), List.copyOf(inventory.getTableNames()));

        assertTrue(inventory.removeTable("Items"));
        assertSame(catalogTable, inventory.getTable("items", false).getTable());
    }

    @Test
    void snapshotKeepsRegisteredObjectsAfterTheLiveSchemaChanges() {
        var live = ConcurrentCalciteSchema.createRootSchema();
        var child = live.add("Inventory", new AbstractSchema());
        var original = new MyTable("Items", new Object[][]{{1, "snapshot"}});
        child.add("Items", original);
        RelProtoDataType itemId = factory -> factory.createSqlType(SqlTypeName.BIGINT);
        child.add("ItemId", itemId);

        var snapshot = live.createSnapshot(new LongSchemaVersion(1));
        var replacement = new MyTable("Items", new Object[][]{{2, "live"}});
        child.add("Items", replacement);
        assertTrue(child.removeType("ItemId"));
        assertTrue(live.removeSubSchema("Inventory"));

        var frozen = snapshot.getSubSchema("inventory", false);
        assertSame(snapshot, frozen.root());
        assertSame(original, frozen.getTable("items", false).getTable());
        assertSame(itemId, frozen.getType("itemid", false).getType());
        assertEquals(List.of("ItemId"), List.copyOf(frozen.getTypeNames()));
        assertSame(replacement, child.getTable("Items", true).getTable());
        assertNull(child.getType("ItemId", true));
        assertNull(live.getSubSchema("Inventory", true));
    }

    @Test
    public void testConcurrentTableAddAndRead() throws Exception {
        CalciteSchema schema = ConcurrentCalciteSchema.createRootSchema();
        int writerCount = 8;
        int readerCount = 4;
        int tablesPerWriter = 250;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(writerCount + readerCount);
        List<Future<?>> futures = new ArrayList<>();

        try {
            for (int writer = 0; writer < writerCount; writer++) {
                int writerIndex = writer;
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int tableIndex = 0; tableIndex < tablesPerWriter; tableIndex++) {
                        String tableName = "table_" + writerIndex + "_" + tableIndex;
                        schema.add(tableName,
                                new MyTable(tableName, new Object[][]{{tableIndex, tableName}}));
                    }
                    return null;
                }));
            }

            for (int reader = 0; reader < readerCount; reader++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int iteration = 0; iteration < 500; iteration++) {
                        for (String tableName : schema.getTableNames()) {
                            assertNotNull(schema.getTable(tableName, true));
                        }
                    }
                    return null;
                }));
            }

            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(writerCount * tablesPerWriter, schema.getTableNames().size());
        for (int writer = 0; writer < writerCount; writer++) {
            for (int tableIndex = 0; tableIndex < tablesPerWriter; tableIndex++) {
                assertNotNull(schema.getTable("TABLE_" + writer + "_" + tableIndex, false));
            }
        }
    }

    @Test
    public void testTablePriority() throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.singletonMap("t0", new MyTable("t0", new Object[][]{{1, "Alice"}}));
            }
        });
        schema.add("t0", new MyTable("t0", new Object[][]{{2, "Bob"}}));

        CalciteSchemaFactory.setGlobalSchema(schema);

        String sql = "select * from t0";

        System.out.println("\n" + sql);
        SqlNode flinkSqlNode = CompileManager.parseSql(sql);
        BindableInterface bindable = new CompileManager().compileSql(flinkSqlNode, schema, Consts.DEFAULT_SCHEMA_NAME, sql);

        Enumerable enumerable = bindable.bind(schema, new ExecuteContextImpl(schema));
        assert enumerable != null;
        List<Object[]> results = enumerable.toList();
        assert results.size() == 1;
        Object[] result = results.get(0);
        System.out.println(Arrays.toString(result));
        assert result.length == 2;
        assert result[0].equals(2);
        assert result[1].equals("Bob");
    }

    public static class MyTable extends SqlRecTable implements ScannableTable {
        public String name;
        public Object[][] data;

        public MyTable(String name, Object[][] data) {
            this.name = name;
            this.data = data;
        }

        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(data);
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
