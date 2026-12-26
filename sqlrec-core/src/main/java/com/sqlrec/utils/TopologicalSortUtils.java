package com.sqlrec.utils;

import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.IfBindable;
import com.sqlrec.runtime.ProxyAllBindable;

import java.util.*;

public class TopologicalSortUtils {
    public record DependencyPlan(
            List<Integer> executionOrder,
            Map<Integer, Set<Integer>> dependencies
    ) {
        public DependencyPlan {
            executionOrder = List.copyOf(executionOrder);
            Map<Integer, Set<Integer>> snapshot = new HashMap<>();
            dependencies.forEach((node, parents) -> snapshot.put(node, Set.copyOf(parents)));
            dependencies = Map.copyOf(snapshot);
        }
    }

    public static DependencyPlan topologicalSort(List<BindableInterface> bindableList) {
        return planDependencies(buildBindableDependency(bindableList));
    }

    static DependencyPlan planDependencies(Map<Integer, Set<Integer>> dependencies) {
        List<Integer> executionOrder = topologicalSort(dependencies);
        return new DependencyPlan(executionOrder, removeRedundantEdges(dependencies, executionOrder));
    }

    private static Map<Integer, Set<Integer>> removeRedundantEdges(
            Map<Integer, Set<Integer>> dependencies, List<Integer> executionOrder) {
        Map<Integer, Set<Integer>> reduced = new HashMap<>();
        for (int node : executionOrder) {
            Set<Integer> parents = dependencies.get(node);
            if (parents.size() < 2) {
                reduced.put(node, parents);
                continue;
            }
            // All parents are already reduced. Only paths of length two or more are indirect.
            Set<Integer> indirect = new HashSet<>();
            Deque<Integer> pending = new ArrayDeque<>(parents);
            while (!pending.isEmpty()) {
                for (int ancestor : reduced.get(pending.removeFirst())) {
                    if (indirect.add(ancestor)) {
                        pending.addLast(ancestor);
                    }
                }
            }
            Set<Integer> direct = new HashSet<>(parents);
            direct.removeAll(indirect);
            reduced.put(node, direct);
        }
        return reduced;
    }

    public static List<Integer> topologicalSort(Map<Integer, Set<Integer>> bindableDependency) {
        Map<Integer, Set<Integer>> forwardDependency = new HashMap<>();
        for (Map.Entry<Integer, Set<Integer>> entry : bindableDependency.entrySet()) {
            for (Integer dependency : entry.getValue()) {
                if (!bindableDependency.containsKey(dependency)) {
                    throw new IllegalArgumentException("unknown dependency node " + dependency
                            + " referenced by node " + entry.getKey());
                }
            }
            forwardDependency.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }

        List<Integer> sortedBindableList = new ArrayList<>();
        while (!forwardDependency.isEmpty()) {
            List<Integer> noDependBindableList = new ArrayList<>();
            for (Map.Entry<Integer, Set<Integer>> entry : forwardDependency.entrySet()) {
                if (entry.getValue().isEmpty()) {
                    noDependBindableList.add(entry.getKey());
                }
            }
            if (noDependBindableList.isEmpty()) {
                throw new IllegalArgumentException("circular dependency: " + forwardDependency.keySet());
            }
            sortedBindableList.addAll(noDependBindableList);
            for (Integer bindableIndex : noDependBindableList) {
                forwardDependency.remove(bindableIndex);
                for (Set<Integer> dependBindableSet : forwardDependency.values()) {
                    dependBindableSet.remove(bindableIndex);
                }
            }
        }

        return sortedBindableList;
    }

    public static Map<Integer, Set<Integer>> buildBindableDependency(List<BindableInterface> bindableList) {
        Map<String, Set<Integer>> readTableToBindableIndex = new HashMap<>();
        Map<String, Set<Integer>> writeTableToBindableIndex = new HashMap<>();
        Map<Integer, Set<Integer>> bindableDependency = new HashMap<>();
        int lastBarrier = -1;

        for (int i = 0; i < bindableList.size(); i++) {
            BindableInterface bindable = bindableList.get(i);
            Set<Integer> dependencies = new HashSet<>();
            bindableDependency.put(i, dependencies);

            boolean executionBarrier = !bindable.isParallelizable() || bindable.containsReturn();
            if (executionBarrier) {
                // The barrier waits for the preceding stage, which already waits for older stages.
                for (int j = lastBarrier + 1; j < i; j++) {
                    dependencies.add(j);
                }
                if (dependencies.isEmpty() && lastBarrier >= 0) {
                    dependencies.add(lastBarrier);
                }
                lastBarrier = i;
                readTableToBindableIndex.clear();
                writeTableToBindableIndex.clear();
                continue;
            }

            if (lastBarrier >= 0) {
                dependencies.add(lastBarrier);
            }
            Set<String> readTables = NodeUtils.normalizeTableNames(bindable.getReadTables());
            Set<String> writeTables = NodeUtils.normalizeTableNames(bindable.getWriteTables());
            for (String readTable : readTables) {
                dependencies.addAll(writeTableToBindableIndex.getOrDefault(readTable, Collections.emptySet()));
            }

            for (String writeTable : writeTables) {
                dependencies.addAll(readTableToBindableIndex.getOrDefault(writeTable, Collections.emptySet()));
                dependencies.addAll(writeTableToBindableIndex.getOrDefault(writeTable, Collections.emptySet()));
            }

            for (String readTable : readTables) {
                readTableToBindableIndex.computeIfAbsent(readTable, k -> new HashSet<>()).add(i);
            }
            for (String writeTable : writeTables) {
                writeTableToBindableIndex.computeIfAbsent(writeTable, k -> new HashSet<>()).add(i);
            }
        }

        return bindableDependency;
    }

    /**
     * Uses direct read edges, never execution barriers or transitive reduction.
     * A cache IF without ELSE can retain the previous result. In-place writes
     * can combine several results, so protect all their writers and inputs.
     */
    public static Set<Integer> findRecoverableUnionSources(List<BindableInterface> bindableList) {
        Map<String, LinkedHashSet<Integer>> tableWriters = new HashMap<>();
        Set<String> nonReplacingWrites = new HashSet<>();
        Map<Integer, Set<Integer>> readDependencies = new HashMap<>();
        Set<Integer> protectedNodes = new HashSet<>();
        for (int i = 0; i < bindableList.size(); i++) {
            BindableInterface bindable = bindableList.get(i);
            String cacheName = NodeUtils.normalizeTableName(bindable.getCacheTableName());
            Set<Integer> producers = new HashSet<>();
            for (String tableName : bindable.getReadTables()) {
                addLastWriter(tableWriters, tableName, producers);
            }
            IfBindable conditional = getIfNode(bindable);
            if (conditional != null) {
                if (cacheName == null) {
                    protectedNodes.add(i);
                } else {
                    for (String name : conditional.getConditionReadTables()) {
                        addLastWriter(tableWriters, name, protectedNodes);
                    }
                    if (conditional.getElseClause() == null) {
                        addLastWriter(tableWriters, cacheName, producers);
                    }
                }
            }
            readDependencies.put(i, producers);
            // A CACHE reading its own table consumes the preceding write.
            for (String tableName : bindable.getWriteTables()) {
                String name = NodeUtils.normalizeTableName(tableName);
                tableWriters.computeIfAbsent(name, k -> new LinkedHashSet<>()).add(i);
                if (!name.equals(cacheName)) {
                    nonReplacingWrites.add(name);
                }
            }
        }
        for (String name : nonReplacingWrites) {
            Set<Integer> writers = tableWriters.get(name);
            if (writers.size() > 1) {
                protectedNodes.addAll(writers);
            }
        }
        protectUpstreamSources(readDependencies, protectedNodes);
        return sourcesFeedingOnlyUnions(bindableList, readDependencies, protectedNodes);
    }

    // Every producer precedes its consumers, so each reverse pass visits consumers first.
    private static void protectUpstreamSources(Map<Integer, Set<Integer>> readDependencies, Set<Integer> protectedNodes) {
        for (int i = readDependencies.size() - 1; i >= 0; i--) {
            if (protectedNodes.contains(i)) {
                protectedNodes.addAll(readDependencies.get(i));
            }
        }
    }

    private static Set<Integer> sourcesFeedingOnlyUnions(List<BindableInterface> bindableList,
            Map<Integer, Set<Integer>> readDependencies, Set<Integer> protectedNodes) {
        Map<Integer, Set<Integer>> tableConsumers = getReverseBindableDependency(readDependencies);
        Set<Integer> unionSources = new HashSet<>();
        for (int i = bindableList.size() - 1; i >= 0; i--) {
            if (protectedNodes.contains(i) || bindableList.get(i).containsReturn()) {
                continue;
            }
            Set<Integer> consumers = tableConsumers.getOrDefault(i, Set.of());
            if (!consumers.isEmpty() && consumers.stream().allMatch(consumer ->
                    bindableList.get(consumer).isUnionSql() || unionSources.contains(consumer))) {
                unionSources.add(i);
            }
        }
        return unionSources;
    }

    private static void addLastWriter(Map<String, LinkedHashSet<Integer>> tableWriters,
            String name, Set<Integer> target) {
        var writers = tableWriters.get(NodeUtils.normalizeTableName(name));
        if (writers != null) {
            target.add(writers.getLast());
        }
    }

    private static IfBindable getIfNode(BindableInterface bindable) {
        // Unwrap execution proxies only; a CALL is a separate function boundary.
        while (bindable instanceof ProxyAllBindable proxy) {
            bindable = proxy.getDelegate();
        }
        return bindable instanceof IfBindable conditional ? conditional : null;
    }

    public static Map<Integer, Set<Integer>> getReverseBindableDependency(
            Map<Integer, Set<Integer>> bindableDependency
    ) {
        Map<Integer, Set<Integer>> reverseBindableDependency = new HashMap<>();
        for (Map.Entry<Integer, Set<Integer>> entry : bindableDependency.entrySet()) {
            Integer bindableIndex = entry.getKey();
            Set<Integer> dependBindableSet = entry.getValue();
            for (Integer dependBindableIndex : dependBindableSet) {
                reverseBindableDependency.computeIfAbsent(dependBindableIndex, k -> new HashSet<>())
                        .add(bindableIndex);
            }
        }
        return reverseBindableDependency;
    }
}
