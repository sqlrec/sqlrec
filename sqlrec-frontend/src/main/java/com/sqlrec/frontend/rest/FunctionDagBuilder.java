package com.sqlrec.frontend.rest;

import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.CacheTableBindable;
import com.sqlrec.runtime.CalciteBindable;
import com.sqlrec.runtime.FunctionProxyBindable;
import com.sqlrec.runtime.IfBindable;
import com.sqlrec.runtime.ProxyAllBindable;
import com.sqlrec.runtime.ReturnBindable;
import com.sqlrec.runtime.SetBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

final class FunctionDagBuilder {
    private FunctionDagBuilder() {
    }

    static Map<String, Object> build(SqlFunctionBindable function) {
        String prefix = function.getName() + ":";
        var statements = function.getBindableList();
        List<Map<String, Object>> nodes = new ArrayList<>();
        List<Map<String, Object>> edges = new ArrayList<>();
        for (int i = 0; i < statements.size(); i++) {
            nodes.add(createDagNode(statements.get(i), i, prefix));
        }
        function.getBindableDependency().forEach((target, sources) -> {
            for (int source : sources) {
                edges.add(createDagEdge(source, target));
            }
        });
        return Map.of("nodes", nodes, "edges", edges);
    }

    private static Map<String, Object> createDagNode(
            BindableInterface bindable,
            int index,
            String functionNamePrefix
    ) {
        String name = bindable.getName();
        Map<String, Object> node = new HashMap<>();
        node.put("id", String.valueOf(index));
        node.put("type", getBindableType(bindable));
        node.put("label", StringUtils.removeStart(name, functionNamePrefix));
        node.put("sql", bindable.getSql());
        node.put("dependencyFunction", bindable.directCallees().stream()
                .map(SqlFunctionBindable::getName)
                .distinct()
                .collect(Collectors.joining(",")));
        node.put("dynamicCalls", MetricsUtils.getNodeDynamicCallCounts(name).entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed().thenComparing(Map.Entry::getKey))
                .map(entry -> Map.of("name", entry.getKey(), "count", entry.getValue()))
                .toList());
        node.put("avgExecTimeMs", MetricsUtils.getNodeAvgExecTimeMs(name));
        node.put("avgDataCount", MetricsUtils.getNodeAvgDataCount(name));
        node.put("logicalPlan", bindable.getLogicalPlan());
        node.put("physicalPlan", bindable.getPhysicalPlan());
        node.put("javaExpression", bindable.getJavaExpression());
        addCacheTableFields(node, bindable);
        return node;
    }

    private static Map<String, Object> createDagEdge(int sourceId, int targetId) {
        Map<String, Object> edge = new HashMap<>();
        edge.put("id", sourceId + "-" + targetId);
        edge.put("source", String.valueOf(sourceId));
        edge.put("target", String.valueOf(targetId));
        return edge;
    }

    private static void addCacheTableFields(Map<String, Object> node, BindableInterface bindable) {
        String cacheTableName = bindable.getCacheTableName();
        List<RelDataTypeField> dataFields = bindable.getCacheTableDataFields();
        if (cacheTableName == null || cacheTableName.isEmpty()
                || dataFields == null || dataFields.isEmpty()) {
            return;
        }

        node.put("cacheTableName", cacheTableName);
        List<Map<String, String>> fields = new ArrayList<>();
        for (RelDataTypeField field : dataFields) {
            Map<String, String> fieldMap = new HashMap<>();
            fieldMap.put("name", field.getName());
            fieldMap.put("type", field.getType().getFullTypeString());
            fields.add(fieldMap);
        }
        node.put("cacheTableDataFields", fields);
    }

    private static String getBindableType(BindableInterface bindable) {
        return switch (bindable) {
            case ProxyAllBindable proxy -> getBindableType(proxy.getDelegate());
            case FunctionProxyBindable ignored -> "function";
            case CacheTableBindable ignored -> "cache";
            case CalciteBindable ignored -> "sql";
            case IfBindable ignored -> "condition";
            case SetBindable ignored -> "set";
            case ReturnBindable ignored -> "return";
            case null, default -> "unknown";
        };
    }
}
