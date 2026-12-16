package com.sqlrec.utils;

import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.FunctionCompiler;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.SetBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.schema.ConcurrentCalciteSchema;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TopologicalSortUtilsTest {

    @Test
    public void testTopologicalSortWithEmptyMap() {
        Map<Integer, Set<Integer>> emptyDependency = new HashMap<>();
        List<Integer> result = TopologicalSortUtils.topologicalSort(emptyDependency);
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testTopologicalSortWithSingleElement() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());

        List<Integer> result = TopologicalSortUtils.topologicalSort(dependency);
        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(0, result.get(0));
    }

    @Test
    public void testTopologicalSortWithLinearDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(1)));

        List<Integer> result = TopologicalSortUtils.topologicalSort(dependency);
        assertNotNull(result);
        assertEquals(3, result.size());
        assertTrue(result.indexOf(0) < result.indexOf(1));
        assertTrue(result.indexOf(1) < result.indexOf(2));
    }

    @Test
    public void testTopologicalSortWithMultipleDependencies() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>());
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));

        List<Integer> result = TopologicalSortUtils.topologicalSort(dependency);
        assertNotNull(result);
        assertEquals(3, result.size());
        assertTrue(result.indexOf(0) < result.indexOf(2));
        assertTrue(result.indexOf(1) < result.indexOf(2));
    }

    @Test
    public void testTopologicalSortWithCircularDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>(Collections.singleton(1)));
        dependency.put(1, new HashSet<>(Collections.singleton(0)));

        assertThrows(RuntimeException.class, () -> {
            TopologicalSortUtils.topologicalSort(dependency);
        });
    }

    @Test
    public void testTopologicalSortRejectsMissingDependencyNode() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.topologicalSort(Map.of(0, Set.of(99))));

        assertTrue(error.getMessage().contains("99"));
        assertFalse(error.getMessage().contains("circular"));
    }

    @Test
    public void testTopologicalSortRejectsSelfDependency() {
        assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.topologicalSort(Map.of(0, Set.of(0))));
    }

    @Test
    public void testTopologicalSortRejectsCycleAlongsideIndependentNodes() {
        Map<Integer, Set<Integer>> dependency = Map.of(
                10, Set.of(), 20, Set.of(30), 30, Set.of(20));

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.topologicalSort(dependency));

        assertTrue(error.getMessage().contains("circular dependency"));
        assertEquals(Set.of(30), dependency.get(20));
    }

    @Test
    public void testTopologicalSortWithSparseUnorderedNodeIds() {
        Map<Integer, Set<Integer>> dependency = Map.of(
                100, Set.of(-7), -7, Set.of(42), 42, Set.of(), 500, Set.of());

        List<Integer> sorted = TopologicalSortUtils.topologicalSort(dependency);

        assertEquals(dependency.keySet(), new HashSet<>(sorted));
        assertEquals(4, sorted.size());
        assertTrue(sorted.indexOf(42) < sorted.indexOf(-7));
        assertTrue(sorted.indexOf(-7) < sorted.indexOf(100));
    }

    @Test
    public void testDependencyPlanRejectsMissingNodesAndCyclesWithoutChangingInput() {
        Map<Integer, Set<Integer>> dependency = Map.of(
                0, Set.of(1, 2), 1, Set.of(2), 2, Set.of(1));

        assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.planDependencies(dependency));
        assertEquals(Set.of(1, 2), dependency.get(0));
        assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.planDependencies(Map.of(0, Set.of(99))));
    }

    @Test
    public void testTopologicalSortDoesNotMutateDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Set.of(0)));

        TopologicalSortUtils.topologicalSort(dependency);

        assertEquals(Set.of(), dependency.get(0));
        assertEquals(Set.of(0), dependency.get(1));
    }

    @Test
    public void testGetReverseBindableDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));

        Map<Integer, Set<Integer>> reverse = TopologicalSortUtils.getReverseBindableDependency(dependency);

        assertNotNull(reverse);
        assertEquals(2, reverse.size());
        assertTrue(reverse.containsKey(0));
        assertTrue(reverse.containsKey(1));
        assertEquals(2, reverse.get(0).size());
        assertTrue(reverse.get(0).contains(1));
        assertTrue(reverse.get(0).contains(2));
        assertEquals(1, reverse.get(1).size());
        assertTrue(reverse.get(1).contains(2));
    }

    @Test
    public void testGetReverseBindableDependencyWithNoEdges() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, Set.of());
        dependency.put(1, Set.of());

        assertTrue(TopologicalSortUtils.getReverseBindableDependency(dependency).isEmpty());
    }

    @Test
    public void testTopologicalSortWithMinimalSqlFunction() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION minimal_function",
                "RETURN"
        ));

        assertEquals(List.of(0), TopologicalSortUtils.topologicalSort(function.getBindableList()).executionOrder());
        assertEquals(Set.of(), function.getBindableDependency().get(0));
    }

    @Test
    public void testBuildBindableDependencyWithNoDependencies() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION independent_writes",
                "CACHE TABLE t1 AS SELECT 1 AS id",
                "CACHE TABLE t2 AS SELECT 2 AS id",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertTrue(dependency.get(0).isEmpty());
        assertTrue(dependency.get(1).isEmpty());
    }

    @Test
    public void testBuildBindableDependencyWithReadAfterWrite() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION read_after_write",
                "CACHE TABLE t1 AS SELECT 1 AS id",
                "SELECT * FROM t1",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertTrue(dependency.get(0).isEmpty());
        assertEquals(Set.of(0), dependency.get(1));
    }

    @Test
    public void testBuildBindableDependencyAllowsConcurrentReads() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION concurrent_reads",
                "CACHE TABLE shared_table AS SELECT 1 AS id",
                "SELECT * FROM shared_table",
                "SELECT * FROM shared_table",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(), dependency.get(0));
        assertEquals(Set.of(0), dependency.get(1));
        assertEquals(Set.of(0), dependency.get(2));
        assertFalse(dependency.get(2).contains(1));
    }

    @Test
    public void testBuildBindableDependencyWithWriteAfterRead() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION write_after_read",
                "DEFINE INPUT TABLE shared_table(id INT)",
                "SELECT * FROM shared_table",
                "CACHE TABLE shared_table AS SELECT 1 AS id",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(0), dependency.get(1));
    }

    @Test
    public void testBuildBindableDependencyDoesNotCreateSelfDependency() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION read_and_write_same_table",
                "DEFINE INPUT TABLE shared_table(id INT)",
                "CACHE TABLE shared_table AS SELECT * FROM shared_table",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(), dependency.get(0));
    }

    @Test
    public void testBuildBindableDependencyCollectsAllPriorReadersAndWriters() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION all_prior_accesses",
                "DEFINE INPUT TABLE Shared_Table(id INT)",
                "SELECT * FROM Shared_Table",
                "CACHE TABLE shared_table AS SELECT 1 AS id",
                "SELECT * FROM SHARED_TABLE",
                "CACHE TABLE Shared_Table AS SELECT 2 AS id",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(), dependency.get(0));
        assertEquals(Set.of(0), dependency.get(1));
        assertEquals(Set.of(1), dependency.get(2));
        assertEquals(Set.of(0, 1, 2), dependency.get(3));
    }

    @Test
    public void testBuildBindableDependencyIsCaseInsensitive() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION case_insensitive_dependency",
                "CACHE TABLE Source_Table AS SELECT 1 AS id",
                "SELECT * FROM source_table",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(0), dependency.get(1));
    }

    @Test
    public void testCompiledFunctionTracksAliasedCacheTableDependency() throws Exception {
        SqlFunctionBindable function = compileFunction(
                List.of(
                        "CREATE SQL FUNCTION alias_dependency",
                        "CACHE TABLE Source_Table AS SELECT 1 AS id",
                        "CACHE TABLE result_cache AS SELECT * FROM source_table AS source_alias",
                        "RETURN result_cache"
                )
        );

        assertEquals(Set.of(0), function.getBindableDependency().get(1));
        assertTrue(function.getBindableDependency().get(2).contains(1));
        assertFalse(function.getReadTables().contains("source_table"));
        assertFalse(function.getWriteTables().contains("source_table"));
    }

    @Test
    public void testCompiledFunctionTracksCacheTableThroughAliasedSubquery() throws Exception {
        SqlFunctionBindable function = compileFunction(
                List.of(
                        "CREATE SQL FUNCTION subquery_dependency",
                        "CACHE TABLE source_table AS SELECT 1 AS id",
                        "CACHE TABLE result_cache AS SELECT * FROM (SELECT * FROM source_table) AS nested_source",
                        "RETURN result_cache"
                )
        );

        assertEquals(Set.of(0), function.getBindableDependency().get(1));
    }

    @Test
    public void testDynamicAsyncFunctionTracksInputTableDependency() throws Exception {
        SqlFunctionBindable function = compileFunction(
                List.of(
                        "CREATE SQL FUNCTION dynamic_async_dependency",
                        "CACHE TABLE Source_Table AS SELECT 1 AS id",
                        "CALL GET('function_name')(source_table) LIKE source_table ASYNC",
                        "RETURN source_table"
                )
        );

        assertEquals(Set.of("source_table"), function.getBindableList().get(1).getReadTables());
        assertEquals(Set.of(0), function.getBindableDependency().get(1));
    }

    private SqlFunctionBindable compileFunction(List<String> sql) throws Exception {
        FunctionCompiler compiler = new FunctionCompiler(
                ConcurrentCalciteSchema.createRootSchema(),
                new CompileManager()
        );
        compiler.compileAllSql(sql);
        return compiler.getFunctionBindable();
    }

    @Test
    public void testBuildBindableDependencyWithWriteAfterWrite() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION write_after_write",
                "CACHE TABLE t1 AS SELECT 1 AS id",
                "CACHE TABLE t1 AS SELECT 2 AS id",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertTrue(dependency.get(0).isEmpty());
        assertEquals(Set.of(0), dependency.get(1));
    }

    @Test
    public void testNonParallelizableNodesConnectAdjacentStages() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION adjacent_stages",
                "CACHE TABLE shared_table AS SELECT 1 AS id",
                "CACHE TABLE other_table AS SELECT 2 AS id",
                "SET barrier_key=barrier_value",
                "ASSERT SELECT id = 1 FROM shared_table",
                "CACHE TABLE shared_table AS SELECT * FROM shared_table",
                "SELECT * FROM shared_table",
                "CACHE TABLE other_table AS SELECT 3 AS id",
                "RETURN shared_table"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Map.of(
                0, Set.of(), 1, Set.of(),
                2, Set.of(0, 1), 3, Set.of(2),
                4, Set.of(3), 5, Set.of(3, 4), 6, Set.of(3),
                7, Set.of(4, 5, 6)), dependency);
        assertEquals(Set.of(4), function.getBindableDependency().get(5));
        assertEquals(Set.of(5, 6), function.getBindableDependency().get(7));
    }

    @Test
    void leadingAndConsecutiveBarriersLeaveTheNextStageParallel() throws Exception {
        var function = compileFunction(List.of(
                "CREATE SQL FUNCTION leading_barriers",
                "SET stage_key=stage_value",
                "ASSERT SELECT TRUE",
                "CACHE TABLE first_table AS SELECT 1 AS id",
                "CACHE TABLE second_table AS SELECT 2 AS id",
                "RETURN first_table"
        ));

        assertEquals(Map.of(0, Set.of(), 1, Set.of(0), 2, Set.of(1), 3, Set.of(1), 4, Set.of(2, 3)),
                TopologicalSortUtils.buildBindableDependency(function.getBindableList()));
    }

    @Test
    void longSequenceOfBarriersBuildsOnlyAdjacentEdges() {
        List<BindableInterface> nodes = Collections.nCopies(300, new SetBindable("key", "value"));
        Map<Integer, Set<Integer>> dependency = TopologicalSortUtils.buildBindableDependency(nodes);

        assertEquals(nodes.size(), dependency.size());
        assertEquals(Set.of(), dependency.get(0));
        for (int i = 1; i < nodes.size(); i++) {
            assertEquals(Set.of(i - 1), dependency.get(i), "node " + i);
        }
        var plan = TopologicalSortUtils.topologicalSort(nodes);
        assertEquals(dependency, plan.dependencies());
        assertEquals(IntStream.range(0, nodes.size()).boxed().toList(), plan.executionOrder());
    }

    @Test
    void tableAccessesUseDirectDependenciesWithinEachStage() {
        List<BindableInterface> nodes = List.of(
                tableNode(Set.of("shared"), Set.of("other")),
                tableNode(Set.of("other"), Set.of("shared")),
                new SetBindable("key", "value"),
                tableNode(Set.of("other"), Set.of("shared")),
                tableNode(Set.of("shared"), Set.of("other")));

        assertEquals(Map.of(0, Set.of(), 1, Set.of(0), 2, Set.of(0, 1), 3, Set.of(2), 4, Set.of(2, 3)),
                TopologicalSortUtils.buildBindableDependency(nodes));
    }

    @Test
    void conditionalWithoutReturnCanShareItsStageWithIndependentNodes() throws Exception {
        var function = compileFunction(List.of(
                "CREATE SQL FUNCTION parallel_conditional",
                "CACHE TABLE flags AS SELECT TRUE AS enabled",
                "CACHE TABLE unrelated AS SELECT 2 AS id",
                "IF (SELECT enabled FROM flags) THEN (CACHE TABLE chosen AS SELECT 7 AS id) "
                        + "ELSE (CACHE TABLE chosen AS SELECT 8 AS id)",
                "CACHE TABLE result_table AS SELECT * FROM chosen",
                "RETURN result_table"
        ));

        assertEquals(Map.of(0, Set.of(), 1, Set.of(), 2, Set.of(0), 3, Set.of(2), 4, Set.of(1, 3)),
                function.getBindableDependency());
    }

    @Test
    void synchronousDynamicCallSeparatesStages() throws Exception {
        var function = compileFunction(List.of(
                "CREATE SQL FUNCTION dynamic_call_barrier",
                "CACHE TABLE source_table AS SELECT 1 AS id",
                "CACHE TABLE unrelated AS SELECT 2 AS id",
                "CALL GET('function_name')(source_table) LIKE source_table",
                "CACHE TABLE result_table AS SELECT * FROM source_table",
                "RETURN result_table"
        ));

        assertEquals(Map.of(0, Set.of(), 1, Set.of(), 2, Set.of(0, 1), 3, Set.of(2), 4, Set.of(3)),
                TopologicalSortUtils.buildBindableDependency(function.getBindableList()));
    }

    @Test
    public void testReturnNodeIsAnExecutionBarrier() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION return_barrier",
                "CACHE TABLE left_table AS SELECT 1 AS id",
                "CACHE TABLE right_table AS SELECT 2 AS id",
                "RETURN"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Set.of(0, 1), dependency.get(2));
        List<Integer> sorted = TopologicalSortUtils.topologicalSort(function.getBindableList()).executionOrder();
        assertTrue(sorted.indexOf(0) < sorted.indexOf(2));
        assertTrue(sorted.indexOf(1) < sorted.indexOf(2));
    }

    @Test
    public void testProxyWrappedNestedReturnStillActsAsExecutionBarrier() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION nested_return_barrier",
                "CACHE TABLE before_table AS SELECT 1 AS id",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id)",
                "CACHE TABLE after_table AS SELECT 2 AS id",
                "RETURN after_table"
        ));
        Map<Integer, Set<Integer>> dependency =
                TopologicalSortUtils.buildBindableDependency(function.getBindableList());

        assertEquals(Map.of(0, Set.of(), 1, Set.of(0), 2, Set.of(1), 3, Set.of(2)), dependency);
    }

    @Test
    public void testExceptionAnalysisUsesReturnDataDependenciesOnly() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION ignored_return_edges",
                "CACHE TABLE unused_table AS SELECT 1 AS id",
                "CACHE TABLE result_table AS SELECT 2 AS id",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertFalse(unionSources.contains(0), "unused non-UNION nodes must not hide failures");
        assertFalse(unionSources.contains(1), "the actual result producer must not hide failures");
        assertFalse(unionSources.contains(2), "RETURN is the result sink");
    }

    @Test
    public void testExceptionAnalysisAllowsSourcesFeedingReturnedUnion() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION returned_union",
                "CACHE TABLE left_table AS SELECT 1 AS id",
                "CACHE TABLE right_table AS SELECT 2 AS id",
                "CACHE TABLE result_table AS " +
                        "SELECT * FROM left_table UNION ALL SELECT * FROM right_table",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertEquals(Set.of(0, 1), unionSources);
    }

    @Test
    public void testExceptionAnalysisTreatsEmptyReturnAsHavingNoDataProducer() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION empty_return",
                "CACHE TABLE unused_table AS SELECT 1 AS id",
                "RETURN"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertTrue(unionSources.isEmpty());
    }

    @Test
    public void testExceptionAnalysisDoesNotIgnoreUnusedNonUnionChain() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION unused_chain",
                "CACHE TABLE unused_source AS SELECT 1 AS id",
                "CACHE TABLE unused_result AS SELECT * FROM unused_source",
                "RETURN"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertTrue(unionSources.isEmpty());
    }

    @Test
    public void testExceptionAnalysisRecognizesOrderedUnion() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION ordered_union",
                "CACHE TABLE left_table AS SELECT 1 AS id",
                "CACHE TABLE right_table AS SELECT 2 AS id",
                "CACHE TABLE result_table AS " +
                        "SELECT * FROM left_table UNION ALL SELECT * FROM right_table ORDER BY id",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertEquals(Set.of(0, 1), unionSources);
    }

    @Test
    public void testExceptionAnalysisRecognizesUnionSubquery() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION nested_union",
                "CACHE TABLE left_table AS SELECT 1 AS id",
                "CACHE TABLE right_table AS SELECT 2 AS id",
                "CACHE TABLE result_table AS SELECT * FROM (" +
                        "SELECT * FROM left_table UNION ALL SELECT * FROM right_table) AS union_result",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertEquals(Set.of(0, 1), unionSources);
    }

    @Test
    public void testExceptionAnalysisIgnoresSetControlEdges() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION union_after_set",
                "CACHE TABLE left_table AS SELECT 1 AS id",
                "SET marker=value",
                "CACHE TABLE right_table AS SELECT 2 AS id",
                "CACHE TABLE result_table AS " +
                        "SELECT * FROM left_table UNION ALL SELECT * FROM right_table",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertEquals(Set.of(0, 2), unionSources);
    }

    @Test
    public void testExceptionAnalysisDoesNotIgnoreSourceWithReturnedConsumer() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION shared_source_consumers",
                "CACHE TABLE source_table AS SELECT 1 AS id",
                "CACHE TABLE unused_table AS " +
                        "SELECT * FROM source_table UNION ALL SELECT * FROM source_table",
                "CACHE TABLE result_table AS SELECT * FROM source_table",
                "RETURN result_table"
        ));
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(function.getBindableList());

        assertFalse(unionSources.contains(0), "one returned consumer makes the shared source non-ignorable");
        assertFalse(unionSources.contains(1), "an unused UNION result is not a UNION branch source");
        assertFalse(unionSources.contains(2));
        assertFalse(unionSources.contains(3));
    }

    @Test
    public void testInPlaceWritesDoNotDiscardEarlierTableProducers() {
        BindableInterface source = mock(BindableInterface.class);
        when(source.getCacheTableName()).thenReturn("source_table");
        when(source.getWriteTables()).thenReturn(Set.of("source_table"));
        BindableInterface union = mock(BindableInterface.class);
        when(union.getReadTables()).thenReturn(Set.of("source_table"));
        when(union.getWriteTables()).thenReturn(Set.of("merged"));
        when(union.getCacheTableName()).thenReturn("merged");
        when(union.isUnionSql()).thenReturn(true);
        BindableInterface insert = mock(BindableInterface.class);
        when(insert.getWriteTables()).thenReturn(Set.of("source_table"));
        BindableInterface result = mock(BindableInterface.class);
        when(result.getReadTables()).thenReturn(Set.of("source_table", "merged"));
        when(result.containsReturn()).thenReturn(true);

        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(
                List.of(source, union, insert, result));

        assertFalse(unionSources.contains(0), "INSERT retains old rows needed by the non-UNION result");
        assertFalse(unionSources.contains(2));
    }

    @Test
    public void testRepeatedWritersProtectOnlyTheirUpstreamNodes() {
        BindableInterface seed = tableNode(Set.of(), Set.of("seed"));
        BindableInterface firstWrite = tableNode(Set.of("seed"), Set.of("My_Table"));
        BindableInterface secondWrite = tableNode(Set.of(), Set.of("MY_TABLE"));
        BindableInterface independentBranch = tableNode(Set.of("seed"), Set.of("branch"));
        BindableInterface union = tableNode(Set.of("my_table", "branch"), Set.of("merged"));
        when(union.isUnionSql()).thenReturn(true);
        BindableInterface result = tableNode(Set.of("merged"), Set.of());
        when(result.containsReturn()).thenReturn(true);

        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(
                List.of(seed, firstWrite, secondWrite, independentBranch, union, result));

        assertFalse(unionSources.contains(0));
        assertFalse(unionSources.contains(1));
        assertFalse(unionSources.contains(2));
        assertTrue(unionSources.contains(3), "sharing a healthy input must not protect a sibling branch");
    }

    @Test
    public void testOneWriterWithCaseVariantsAndSelfReadIsNotMultipleWriters() {
        BindableInterface source = tableNode(Set.of("my_table"), Set.of("My_Table", "MY_TABLE"));
        BindableInterface union = tableNode(Set.of("my_table"), Set.of("merged"));
        when(union.isUnionSql()).thenReturn(true);
        BindableInterface result = tableNode(Set.of("merged"), Set.of());
        when(result.containsReturn()).thenReturn(true);
        List<BindableInterface> nodes = List.of(source, union, result);

        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(nodes);

        assertTrue(unionSources.contains(0));
        assertEquals(Set.of(), TopologicalSortUtils.buildBindableDependency(nodes).get(0));
    }

    private BindableInterface tableNode(Set<String> reads, Set<String> writes) {
        BindableInterface node = mock(BindableInterface.class);
        when(node.getReadTables()).thenReturn(reads);
        when(node.getWriteTables()).thenReturn(writes);
        when(node.isParallelizable()).thenReturn(true);
        return node;
    }

    @Test
    public void testTopologicalSortWithSqlFunctionBindables() throws Exception {
        SqlFunctionBindable function = compileFunction(List.of(
                "CREATE SQL FUNCTION sorted_sql_bindables",
                "CACHE TABLE t1 AS SELECT 1 AS id",
                "CACHE TABLE t2 AS SELECT * FROM t1",
                "SELECT * FROM t2",
                "RETURN"
        ));

        TopologicalSortUtils.DependencyPlan result =
                TopologicalSortUtils.topologicalSort(function.getBindableList());

        assertEquals(List.of(0, 1, 2, 3), result.executionOrder());
        assertEquals(Set.of(), result.dependencies().get(0));
        assertEquals(Set.of(0), result.dependencies().get(1));
        assertEquals(Set.of(1), result.dependencies().get(2));
        assertEquals(Set.of(2), result.dependencies().get(3));
    }

    @Test
    public void testDependencyPlanWithNoBindables() {
        TopologicalSortUtils.DependencyPlan plan = TopologicalSortUtils.topologicalSort(List.of());
        assertTrue(plan.executionOrder().isEmpty());
        assertTrue(plan.dependencies().isEmpty());
    }

    @Test
    public void testDependencyPlanWithSingleNode() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.get(0).isEmpty());
    }

    @Test
    public void testDependencyPlanSimpleChain() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(3, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(1));
        assertFalse(result.get(2).contains(0));
    }

    @Test
    public void testDependencyPlanNoRedundancy() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>());
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(3, result.size());
        assertTrue(result.get(0).isEmpty());
        assertTrue(result.get(1).isEmpty());
        assertEquals(2, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertTrue(result.get(2).contains(1));
    }

    @Test
    public void testDependencyPlanDiamond() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 1, 2)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(4, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(2, result.get(3).size());
        assertTrue(result.get(3).contains(1));
        assertTrue(result.get(3).contains(2));
        assertFalse(result.get(3).contains(0));
    }

    @Test
    public void testDependencyPlanLongChain() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 1, 2, 3)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(5, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(1));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(2));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
    }

    @Test
    public void testDependencyPlanMultiplePaths() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Arrays.asList(1, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 1, 2, 3)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(5, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(2, result.get(3).size());
        assertTrue(result.get(3).contains(1));
        assertTrue(result.get(3).contains(2));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
    }

    @Test
    public void testDependencyPlanComplexGraph() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Arrays.asList(1, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 3)));
        dependency.put(5, new HashSet<>(Arrays.asList(0, 1, 2, 3, 4)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(6, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(2, result.get(3).size());
        assertTrue(result.get(3).contains(1));
        assertTrue(result.get(3).contains(2));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
        assertEquals(1, result.get(5).size());
        assertTrue(result.get(5).contains(4));
    }

    @Test
    public void testDependencyPlanPreservesOriginal() {
        Map<Integer, Set<Integer>> original = new HashMap<>();
        original.put(0, new HashSet<>());
        original.put(1, new HashSet<>(Collections.singleton(0)));
        original.put(2, new HashSet<>(Arrays.asList(0, 1)));

        Map<Integer, Set<Integer>> copy = new HashMap<>();
        for (Map.Entry<Integer, Set<Integer>> entry : original.entrySet()) {
            copy.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }

        TopologicalSortUtils.planDependencies(original);

        assertEquals(copy, original);
    }

    @Test
    public void testDependencyPlanWithSelfDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>(Collections.singleton(0)));

        assertThrows(IllegalArgumentException.class,
                () -> TopologicalSortUtils.planDependencies(dependency));
        assertEquals(Set.of(0), dependency.get(0));
    }

    @Test
    public void testDependencyPlanWithIsolatedNodes() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>());
        dependency.put(2, new HashSet<>());

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(3, result.size());
        assertTrue(result.get(0).isEmpty());
        assertTrue(result.get(1).isEmpty());
        assertTrue(result.get(2).isEmpty());
    }

    @Test
    public void testDependencyPlanWithPartialRedundancy() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 1)));
        dependency.put(4, new HashSet<>(Arrays.asList(1, 2)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(5, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(1));
        assertFalse(result.get(3).contains(0));
        assertEquals(2, result.get(4).size());
        assertTrue(result.get(4).contains(1));
        assertTrue(result.get(4).contains(2));
    }

    @Test
    public void testDependencyPlanDeepChain() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        for (int i = 1; i <= 10; i++) {
            Set<Integer> deps = new HashSet<>();
            for (int j = 0; j < i; j++) {
                deps.add(j);
            }
            dependency.put(i, deps);
        }

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(11, result.size());
        assertTrue(result.get(0).isEmpty());
        for (int i = 1; i <= 10; i++) {
            assertEquals(1, result.get(i).size());
            assertTrue(result.get(i).contains(i - 1));
        }
    }

    @Test
    public void testDependencyPlanWithTransitiveReduction() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 1, 2, 3)));
        dependency.put(5, new HashSet<>(Arrays.asList(0, 2, 4)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(6, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(1));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(2));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
        assertEquals(1, result.get(5).size());
        assertTrue(result.get(5).contains(4));
    }

    @Test
    public void testDependencyPlanMultipleSources() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>());
        dependency.put(2, new HashSet<>(Arrays.asList(0, 1)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 1, 2, 3)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(5, result.size());
        assertTrue(result.get(0).isEmpty());
        assertTrue(result.get(1).isEmpty());
        assertEquals(2, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertTrue(result.get(2).contains(1));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(2));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
    }

    @Test
    public void testDependencyPlanWithThreeWayBranch() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Collections.singleton(0)));
        dependency.put(4, new HashSet<>(Arrays.asList(1, 2, 3)));
        dependency.put(5, new HashSet<>(Arrays.asList(0, 1, 2, 3, 4)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(6, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(0));
        assertEquals(3, result.get(4).size());
        assertTrue(result.get(4).contains(1));
        assertTrue(result.get(4).contains(2));
        assertTrue(result.get(4).contains(3));
        assertEquals(1, result.get(5).size());
        assertTrue(result.get(5).contains(4));
    }

    @Test
    public void testDependencyPlanWithMixedDepths() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(0)));
        dependency.put(3, new HashSet<>(Collections.singleton(1)));
        dependency.put(4, new HashSet<>(Collections.singleton(2)));
        dependency.put(5, new HashSet<>(Arrays.asList(0, 1, 2, 3, 4)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(6, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(0));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(1));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(2));
        assertEquals(2, result.get(5).size());
        assertTrue(result.get(5).contains(3));
        assertTrue(result.get(5).contains(4));
    }

    @Test
    public void testDependencyPlanWithSkipLevelDependency() {
        Map<Integer, Set<Integer>> dependency = new HashMap<>();
        dependency.put(0, new HashSet<>());
        dependency.put(1, new HashSet<>(Collections.singleton(0)));
        dependency.put(2, new HashSet<>(Collections.singleton(1)));
        dependency.put(3, new HashSet<>(Arrays.asList(0, 2)));
        dependency.put(4, new HashSet<>(Arrays.asList(0, 1, 2, 3)));

        Map<Integer, Set<Integer>> result = TopologicalSortUtils.planDependencies(dependency).dependencies();

        assertNotNull(result);
        assertEquals(5, result.size());
        assertTrue(result.get(0).isEmpty());
        assertEquals(1, result.get(1).size());
        assertTrue(result.get(1).contains(0));
        assertEquals(1, result.get(2).size());
        assertTrue(result.get(2).contains(1));
        assertEquals(1, result.get(3).size());
        assertTrue(result.get(3).contains(2));
        assertFalse(result.get(3).contains(0));
        assertEquals(1, result.get(4).size());
        assertTrue(result.get(4).contains(3));
    }

    @Test
    public void testDependencyPlanKeepsExecutionOrderAfterRemovingRedundantEdges() {
        Map<Integer, Set<Integer>> dependency = Map.of(
                0, Set.of(), 1, Set.of(0), 2, Set.of(), 3, Set.of(0, 1, 2));

        TopologicalSortUtils.DependencyPlan plan = TopologicalSortUtils.planDependencies(dependency);

        assertEquals(Set.of(1, 2), plan.dependencies().get(3));
        assertEquals(List.of(0, 2, 1, 3), plan.executionOrder());
        assertEquals(TopologicalSortUtils.topologicalSort(plan.dependencies()), plan.executionOrder());
    }

}
