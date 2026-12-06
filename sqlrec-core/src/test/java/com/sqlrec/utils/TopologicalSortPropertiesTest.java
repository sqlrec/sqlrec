package com.sqlrec.utils;

import com.sqlrec.runtime.BindableInterface;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TopologicalSortPropertiesTest {
    @Test
    void reductionPreservesReachabilityAndSortRespectsEveryOriginalEdge() {
        Random random = new Random(20261017);
        for (int trial = 0; trial < 100; trial++) {
            List<Integer> nodes = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                nodes.add(i * 17 - 100);
            }
            Collections.shuffle(nodes, random);
            Map<Integer, Set<Integer>> dependency = new HashMap<>();
            for (int i = 0; i < nodes.size(); i++) {
                Set<Integer> predecessors = new HashSet<>();
                for (int j = 0; j < i; j++) {
                    if (random.nextBoolean()) {
                        predecessors.add(nodes.get(j));
                    }
                }
                dependency.put(nodes.get(i), Set.copyOf(predecessors));
            }
            Map<Integer, Set<Integer>> original = Map.copyOf(dependency);
            TopologicalSortUtils.DependencyPlan plan = TopologicalSortUtils.planDependencies(dependency);
            Map<Integer, Set<Integer>> reduced = plan.dependencies();
            List<Integer> sorted = plan.executionOrder();

            assertEquals(original, dependency);
            assertEquals(nodes.size(), sorted.size());
            assertEquals(dependency.keySet(), new HashSet<>(sorted));
            for (int node : nodes) {
                assertEquals(reachableFrom(dependency, dependency.get(node)),
                        reachableFrom(reduced, reduced.get(node)));
                for (int predecessor : dependency.get(node)) {
                    assertTrue(sorted.indexOf(predecessor) < sorted.indexOf(node));
                }
                for (int predecessor : reduced.get(node)) {
                    Set<Integer> otherPredecessors = new HashSet<>(reduced.get(node));
                    otherPredecessors.remove(predecessor);
                    assertFalse(reachableFrom(reduced, otherPredecessors).contains(predecessor),
                            "a reduced edge must not have an alternative path");
                }
            }
        }
    }

    @Test
    void stagedPlansPreserveExactlyTheTableAndBarrierOrdering() {
        List<Statement> kinds = List.of(
                statement(true, false, Set.of(), Set.of()),
                statement(true, false, Set.of("items"), Set.of()),
                statement(true, false, Set.of(), Set.of("items")),
                statement(true, false, Set.of("items"), Set.of("results")),
                statement(true, false, Set.of("results"), Set.of("items")),
                statement(false, false, Set.of("items"), Set.of("results")),
                statement(true, true, Set.of("results"), Set.of()));
        var random = new Random(20261206);
        for (int trial = 0; trial < 500; trial++) {
            int size = random.nextInt(40);
            List<Statement> statements = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                statements.add(kinds.get(random.nextInt(kinds.size())));
            }

            Map<Integer, Set<Integer>> required = new HashMap<>();
            for (int i = 0; i < size; i++) {
                var current = statements.get(i);
                Set<Integer> predecessors = new HashSet<>();
                for (int j = 0; j < i; j++) {
                    var previous = statements.get(j);
                    if (current.barrier() || previous.barrier()
                            || !Collections.disjoint(previous.writes(), current.reads())
                            || !Collections.disjoint(previous.writes(), current.writes())
                            || !Collections.disjoint(previous.reads(), current.writes())) {
                        predecessors.add(j);
                    }
                }
                required.put(i, predecessors);
            }

            var plan = TopologicalSortUtils.topologicalSort(statements.stream().map(Statement::bindable).toList());

            assertEquals(TopologicalSortUtils.topologicalSort(required), plan.executionOrder());
            for (int i = 0; i < size; i++) {
                assertEquals(reachableFrom(required, required.get(i)),
                        reachableFrom(plan.dependencies(), plan.dependencies().get(i)), "trial " + trial + ", node " + i);
            }
        }
    }

    private static Statement statement(boolean parallelizable, boolean returns, Set<String> reads, Set<String> writes) {
        var bindable = mock(BindableInterface.class);
        when(bindable.isParallelizable()).thenReturn(parallelizable);
        when(bindable.containsReturn()).thenReturn(returns);
        when(bindable.getReadTables()).thenReturn(reads);
        when(bindable.getWriteTables()).thenReturn(writes);
        return new Statement(bindable, !parallelizable || returns, reads, writes);
    }

    private record Statement(BindableInterface bindable, boolean barrier, Set<String> reads, Set<String> writes) {
    }

    private Set<Integer> reachableFrom(Map<Integer, Set<Integer>> graph, Set<Integer> predecessors) {
        Set<Integer> visited = new HashSet<>();
        Deque<Integer> remaining = new ArrayDeque<>(predecessors);
        while (!remaining.isEmpty()) {
            int current = remaining.removeFirst();
            if (visited.add(current)) {
                remaining.addAll(graph.get(current));
            }
        }
        return visited;
    }
}
