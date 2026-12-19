package com.sqlrec.compiler;

import com.sqlrec.entity.SqlFunction;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
class CompileManagerTest {

    @Test
    void updateFunctionBindable() throws Exception {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        SqlFunction sqlFunction = new SqlFunction();
        sqlFunction.setName("test");
        sqlFunction.setSqlList("[\"create sql function test\", \"cache table t as select 1 as a\", \"return t\"]");
        sqlFunction.setCreatedAt(System.currentTimeMillis());
        sqlFunction.setUpdatedAt(System.currentTimeMillis());
        db.upsertSqlFunction(sqlFunction);

        SqlFunctionBindable original = new CompileManager().requireSqlFunction("test");
        assertSame(original, new CompileManager().requireSqlFunction("test"));

        sqlFunction.setUpdatedAt(System.currentTimeMillis());
        db.upsertSqlFunction(sqlFunction);
        SqlFunction sqlFunction2 = db.getSqlFunction("test");
        assertEquals(sqlFunction2.getUpdatedAt(), sqlFunction.getUpdatedAt());

        SqlFunctionCache.invalidateAll();
        SqlFunctionBindable recompiled = new CompileManager().requireSqlFunction("test");
        assertNotSame(original, recompiled);

        db.deleteSqlFunction("test");
        SqlFunctionCache.invalidateAll();
        assertThrows(Exception.class, () -> new CompileManager().requireSqlFunction("test"));
    }
}
