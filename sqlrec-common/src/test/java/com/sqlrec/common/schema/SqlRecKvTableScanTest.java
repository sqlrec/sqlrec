package com.sqlrec.common.schema;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlRecKvTableScanTest {

    @Test
    void primaryKeyOnlyTableExtractsCandidateFromAndCondition() {
        List<RexNode> filters = createAndFilters();
        CandidateTable table = new CandidateTable(true);

        List<Object[]> rows = table.scan(null, filters).toList();

        assertEquals(1, rows.size());
        assertEquals(1, rows.get(0)[0]);
        assertEquals(Collections.singleton(1), table.requestedKeys);
        assertFalse(table.scanImplCalled);
        assertEquals(1, filters.size(), "the complete filter must remain available to the residual calc");
    }

    @Test
    void generalTableReceivesCompleteCondition() {
        List<RexNode> filters = createAndFilters();
        CandidateTable table = new CandidateTable(false);

        table.scan(null, filters).toList();

        assertTrue(table.scanImplCalled);
        assertSame(filters, table.receivedFilters);
        assertTrue(table.requestedKeys.isEmpty());
    }

    @Test
    void primaryKeyOnlyTableIgnoresNonPrimaryKeyConditionWhenFetchingCandidates() {
        CandidateTable table = new CandidateTable(true);
        JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();
        RexBuilder rexBuilder = new RexBuilder(typeFactory);
        List<RexNode> filters = new ArrayList<>();
        filters.add(rexBuilder.makeCall(
                SqlStdOperatorTable.GREATER_THAN,
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 1),
                rexBuilder.makeExactLiteral(BigDecimal.valueOf(20))));

        table.scan(null, filters).toList();

        assertNotSame(filters, table.receivedFilters);
        assertTrue(table.receivedFilters.isEmpty());
        assertTrue(table.requestedKeys.isEmpty());
    }

    private List<RexNode> createAndFilters() {
        JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();
        RexBuilder rexBuilder = new RexBuilder(typeFactory);
        RexInputRef id = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 0);
        RexInputRef name = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 1);
        RexNode idEquals = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, id,
                rexBuilder.makeExactLiteral(BigDecimal.ONE));
        RexNode nameEquals = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, name,
                rexBuilder.makeLiteral("Alice"));
        return new ArrayList<>(Collections.singletonList(
                rexBuilder.makeCall(SqlStdOperatorTable.AND, idEquals, nameEquals)));
    }

    @Test
    void runtimeFieldsAreReusedAcrossScansAndCacheOperationsPerTable() {
        CandidateTable table = new CandidateTable(true);
        table.initCache(100, 60);
        assertEquals(0, table.rowTypeBuilds);

        table.scan(null, createAndFilters()).toList();
        assertEquals(1, table.getByPrimaryKey(Set.of("1")).get(1).get(0)[0]);
        assertEquals(1, table.lookupCount);
        table.invalidateCache(new Object[]{1L, "Alice"});
        assertTrue(table.getCachedByPrimaryKey(Set.of(1)).isEmpty());
        table.scan(null, Collections.emptyList()).toList();
        assertTrue(table.scanImplCalled);
        assertEquals(1, table.rowTypeBuilds);

        CandidateTable other = new CandidateTable(true);
        assertEquals(SqlTypeName.INTEGER, other.getPrimaryKeyType());
        assertEquals(1, other.rowTypeBuilds);
    }

    @Test
    void cachedLookupNormalizesKeysAndNeverQueriesBackend() {
        CandidateTable table = new CandidateTable(true);
        table.initCache(100, 60);
        assertTrue(table.getCachedByPrimaryKey(Set.of(1)).isEmpty());
        assertEquals(0, table.lookupCount);

        table.getByPrimaryKey(Set.of(1));
        Map<Object, List<Object[]>> cached = table.getCachedByPrimaryKey(Set.of("1", BigDecimal.valueOf(2)));
        assertEquals(Set.of(1), cached.keySet());
        assertEquals("Alice", cached.get(1).get(0)[1]);
        assertEquals(1, table.lookupCount);

        table.invalidateCache(new Object[]{1, "Alice"});
        assertTrue(table.getCachedByPrimaryKey(Set.of(1)).isEmpty());
        assertEquals(1, table.lookupCount);
    }

    @Test
    void cachedLookupWithoutCacheOrKeysIsEmpty() {
        CandidateTable table = new CandidateTable(true);
        assertTrue(table.getCachedByPrimaryKey(Set.of(1)).isEmpty());
        table.initCache(100, 60);
        assertTrue(table.getCachedByPrimaryKey(Collections.emptySet()).isEmpty());
        assertEquals(0, table.lookupCount);
    }

    @Test
    void cacheInvalidationSkipsNullPrimaryKeys() {
        CandidateTable table = new CandidateTable(true);
        table.initCache(100, 60);
        table.getByPrimaryKey(Set.of(1));

        table.invalidateCache(new Object[]{null, "Alice"});

        assertEquals(Set.of(1), table.getCachedByPrimaryKey(Set.of(1)).keySet());
    }

    @Test
    void uncachedLookupNormalizesBackendKeysAndRows() {
        CandidateTable table = new CandidateTable(true);

        Map<Object, List<Object[]>> rows = table.getByPrimaryKey(Set.of("1", BigDecimal.valueOf(2)));

        assertEquals(Set.of(1, 2), table.requestedKeys);
        assertEquals(Set.of(1, 2), rows.keySet());
        assertEquals(1, rows.get(1).get(0)[0]);
        assertEquals(2, rows.get(2).get(0)[0]);
        assertEquals("Bob", rows.get(2).get(0)[1]);
        table.getByPrimaryKey(Set.of(1));
        assertEquals(2, table.lookupCount, "disabled caching must query the backend again");
    }

    @Test
    void cachedLookupLoadsOnlyMissingKeysAndCachesNormalizedRows() {
        CandidateTable table = new CandidateTable(true);
        table.initCache(100, 60);
        table.getByPrimaryKey(Set.of("1"));

        Map<Object, List<Object[]>> rows = table.getByPrimaryKey(Set.of(1L, "2", 3));

        assertEquals(Set.of(2, 3), table.requestedKeys);
        assertEquals(Set.of(1, 2), rows.keySet(), "absent backend rows must remain absent");
        assertEquals(1, rows.get(1).get(0)[0]);
        assertEquals(2, rows.get(2).get(0)[0]);
        assertSame(rows.get(2), table.getCachedByPrimaryKey(Set.of(2L)).get(2));
        assertTrue(table.getCachedByPrimaryKey(Set.of(3)).isEmpty());

        Map<Object, List<Object[]>> cached = table.getByPrimaryKey(Set.of("1", 2L));
        assertEquals(Set.of(1, 2), cached.keySet());
        assertSame(rows.get(1), cached.get(1));
        assertSame(rows.get(2), cached.get(2));
        assertEquals(2, table.lookupCount, "fully cached lookups must not query the backend");
    }

    private static final class CandidateTable extends SqlRecKvTable {
        private final boolean primaryKeyOnly;
        private boolean scanImplCalled;
        private List<RexNode> receivedFilters;
        private Set<Object> requestedKeys = Collections.emptySet();
        private int lookupCount;
        private int rowTypeBuilds;

        private CandidateTable(boolean primaryKeyOnly) {
            this.primaryKeyOnly = primaryKeyOnly;
        }

        @Override
        protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
            scanImplCalled = true;
            receivedFilters = filters;
            return Linq4j.asEnumerable(Collections.singletonList(new Object[]{2, "Bob"}));
        }

        @Override
        public int getPrimaryKeyIndex() {
            return 0;
        }

        @Override
        public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keySet) {
            lookupCount++;
            requestedKeys = keySet;
            Map<Object, List<Object[]>> rows = new HashMap<>();
            for (Object key : keySet) {
                int id = (Integer) key;
                if (id == 1 || id == 2) {
                    // Backend key and cell representations differ from the declared INTEGER type.
                    rows.put(String.valueOf(id),
                            Collections.singletonList(new Object[]{(long) id, id == 1 ? "Alice" : "Bob"}));
                }
            }
            return rows;
        }

        @Override
        public boolean onlyFilterByPrimaryKey() {
            return primaryKeyOnly;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            rowTypeBuilds++;
            return typeFactory.builder()
                    .add("id", SqlTypeName.INTEGER)
                    .add("name", SqlTypeName.VARCHAR)
                    .build();
        }

        @Override
        public Collection<Object[]> getModifiableCollection() {
            return new ArrayList<>();
        }
    }
}
