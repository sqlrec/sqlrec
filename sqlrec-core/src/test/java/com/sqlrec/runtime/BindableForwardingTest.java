package com.sqlrec.runtime;

import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.utils.DataTypeUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Guard against forgotten forwarding overrides in wrapper bindables.
 * SQL function dependencies must survive every bindable wrapper layer.
 */
public class BindableForwardingTest {
    private final SqlFunctionBindable first = mock(SqlFunctionBindable.class);
    private final SqlFunctionBindable second = mock(SqlFunctionBindable.class);
    private final SqlFunctionBindable shared = mock(SqlFunctionBindable.class);


    @Test
    void cacheWrapperKeepsItsIdentityOutputAndReturnSemantics() {
        StubBindable inner = new StubBindable(List.of(first), "plan");
        inner.setName("inner");
        inner.setSql("inner SQL");
        CacheTableBindable cache = new CacheTableBindable("cached", new ReturnBindable(inner));
        ProxyAllBindable proxy = new ProxyAllBindable(cache);
        proxy.setName("cache node");
        proxy.setSql("cache SQL");
        proxy.setIgnoreException(true);

        assertEquals("inner", inner.getName());
        assertEquals("inner SQL", inner.getSql());
        assertEquals("cache node", cache.getName());
        assertEquals("cache SQL", cache.getSql());
        assertTrue(cache.isIgnoreException());
        assertFalse(inner.isIgnoreException());
        assertFalse(proxy.containsReturn());
        assertEquals(Arrays.asList("table_name", "count"), proxy.getReturnDataFields().stream()
                .map(RelDataTypeField::getName).toList());
        assertEquals(Set.of("cached"), proxy.getWriteTables());
        assertEquals("cached", proxy.getCacheTableName());
        assertEquals(List.of(first), proxy.directCallees());
        assertEquals("plan", proxy.getLogicalPlan());
    }

    @Test
    void tableReturnHasNoCallees() {
        ReturnBindable tableReturn = new ReturnBindable("input", Collections.emptyList());
        assertTrue(tableReturn.directCallees().isEmpty());
        assertNull(tableReturn.getLogicalPlan());
        assertFalse(tableReturn.isUnionSql());
        assertTrue(tableReturn.containsReturn());
        assertTrue(tableReturn.isParallelizable());
        assertFalse(tableReturn.isTimeoutAble(null, new ExecuteContextImpl(CalciteSchema.createRootSchema(false))));
        assertEquals(Set.of("input"), tableReturn.getReadTables());
    }

    private static class StubBindable extends BindableInterface {
        private final List<SqlFunctionBindable> callees;
        private final String logicalPlan;

        StubBindable(List<SqlFunctionBindable> callees, String logicalPlan) {
            this.callees = callees;
            this.logicalPlan = logicalPlan;
        }

        @Override
        public Enumerable<Object[]> bind(CalciteSchema schema, ExecuteContext context) {
            return Linq4j.emptyEnumerable();
        }

        @Override
        public List<RelDataTypeField> getReturnDataFields() {
            return Collections.singletonList(
                    DataTypeUtils.getRelDataTypeField("a", 0, SqlTypeName.INTEGER)
            );
        }

        @Override
        public boolean isParallelizable() {
            return true;
        }

        @Override
        public Set<String> getReadTables() {
            return new HashSet<>(Collections.singletonList("SRC"));
        }

        @Override
        public Set<String> getWriteTables() {
            return new HashSet<>();
        }

        @Override
        public boolean isUnionSql() {
            return true;
        }

        @Override
        public List<SqlFunctionBindable> directCallees() {
            return callees;
        }

        @Override
        public String getLogicalPlan() {
            return logicalPlan;
        }

        @Override
        public String getPhysicalPlan() {
            return logicalPlan == null ? null : logicalPlan + "-physical";
        }

        @Override
        public String getJavaExpression() {
            return logicalPlan == null ? null : logicalPlan + "-java";
        }
    }

    private CalciteBindable newConditionBindable() {
        return new CalciteBindable(
                new HashMap<>(),
                dataContext -> Linq4j.emptyEnumerable(),
                null, null, null, null, null
        );
    }

    @Test
    void cacheTableBindableForwardsDependencyAndPlanMetadata() {
        StubBindable inner = new StubBindable(List.of(first), "logical-a");
        CacheTableBindable cacheTable = new CacheTableBindable("t", inner);

        assertEquals(List.of(first), cacheTable.directCallees());
        assertEquals(Collections.singleton("SRC"), cacheTable.getReadTables());
        assertEquals(Collections.singleton("t"), cacheTable.getWriteTables());
        assertTrue(cacheTable.isParallelizable());
        assertTrue(cacheTable.isUnionSql());
        assertEquals("logical-a", cacheTable.getLogicalPlan());
        assertEquals("logical-a-physical", cacheTable.getPhysicalPlan());
        assertEquals("logical-a-java", cacheTable.getJavaExpression());
    }

    @Test
    void ifCacheBindableMergesBothBranchDependencies() {
        StubBindable thenInner = new StubBindable(List.of(first, shared), null);
        StubBindable elseInner = new StubBindable(List.of(second, shared), null);
        IfBindable ifCache = new IfBindable(
                newConditionBindable(),
                new CacheTableBindable("t", thenInner),
                new CacheTableBindable("t", elseInner),
                false
        );

        assertEquals(List.of(first, shared, second, shared), ifCache.directCallees());
    }

    @Test
    void ifCacheBindableWithoutElseKeepsThenDependency() {
        StubBindable thenInner = new StubBindable(List.of(first), null);
        IfBindable ifCache = new IfBindable(
                newConditionBindable(),
                new CacheTableBindable("t", thenInner),
                null,
                false
        );

        assertEquals(List.of(first), ifCache.directCallees());
    }

    @Test
    void proxyAllBindableForwardsDependencyAndPlanMetadata() {
        StubBindable inner = new StubBindable(List.of(first), "logical-a");
        ProxyAllBindable proxy = new ProxyAllBindable(inner);

        assertEquals(List.of(first), proxy.directCallees());
        assertEquals(Collections.singleton("SRC"), proxy.getReadTables());
        assertTrue(proxy.isParallelizable());
        assertTrue(proxy.isUnionSql());
        assertEquals("logical-a", proxy.getLogicalPlan());
        assertEquals("logical-a-physical", proxy.getPhysicalPlan());
        assertEquals("logical-a-java", proxy.getJavaExpression());
    }

    @Test
    void wrapperChainKeepsDependencyEndToEnd() {
        // simulates a function body node: proxy -> cache table -> call function
        StubBindable callNode = new StubBindable(List.of(first), null);
        ProxyAllBindable node = new ProxyAllBindable(new CacheTableBindable("t", callNode));

        assertEquals(List.of(first), node.directCallees());
    }

    @Test
    void returnBindableForwardsDependencyAndPlanMetadata() {
        StubBindable inner = new StubBindable(List.of(first), "logical-a");
        ReturnBindable returnBindable = new ReturnBindable(inner);

        assertTrue(returnBindable.containsReturn());
        assertEquals(List.of(first), returnBindable.directCallees());
        assertEquals(Collections.singleton("SRC"), returnBindable.getReadTables());
        assertEquals("logical-a", returnBindable.getLogicalPlan());
        assertEquals("logical-a-physical", returnBindable.getPhysicalPlan());
        assertEquals("logical-a-java", returnBindable.getJavaExpression());
    }

    @Test
    void ifReturnMergesDependenciesFromBothBranches() {
        ReturnBindable thenReturn = new ReturnBindable(new StubBindable(List.of(first), null));
        ReturnBindable elseReturn = new ReturnBindable(new StubBindable(List.of(second), null));
        IfBindable ifReturn = new IfBindable(
                newConditionBindable(),
                thenReturn,
                elseReturn,
                false
        );

        assertTrue(ifReturn.containsReturn());
        assertEquals(List.of(first, second), ifReturn.directCallees());
        assertEquals(Set.of("SRC"), ifReturn.getReadTables());
    }

    @Test
    void proxyForwardsContainsReturn() {
        ProxyAllBindable proxy = new ProxyAllBindable(new ReturnBindable());

        assertTrue(proxy.containsReturn());
    }
}
