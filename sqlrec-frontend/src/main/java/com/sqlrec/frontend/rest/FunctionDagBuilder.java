package com.sqlrec.frontend.rest;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.utils.MetricsUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.CacheTableBindable;
import com.sqlrec.runtime.CalciteBindable;
import com.sqlrec.runtime.FunctionProxyBindable;
import com.sqlrec.runtime.IfBindable;
import com.sqlrec.runtime.ProxyAllBindable;
import com.sqlrec.runtime.ReturnBindable;
import com.sqlrec.runtime.SetBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.search.Search;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.ToDoubleFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

final class FunctionDagBuilder {
    private static final Logger logger = LoggerFactory.getLogger(FunctionDagBuilder.class);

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
        node.put("avgExecTimeMs", getNodeAvgExecTime(name));
        node.put("avgDataCount", getNodeAvgDataCount(name));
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
        if (bindable instanceof ProxyAllBindable proxyAllBindable) {
            return getBindableType(proxyAllBindable.getDelegate());
        }
        if (bindable instanceof FunctionProxyBindable) {
            return "function";
        }
        if (bindable instanceof CacheTableBindable) {
            return "cache";
        }
        if (bindable instanceof CalciteBindable) {
            return "sql";
        }
        if (bindable instanceof IfBindable) {
            return "condition";
        }
        if (bindable instanceof SetBindable) {
            return "set";
        }
        if (bindable instanceof ReturnBindable) {
            return "return";
        }
        return "unknown";
    }

    private static double getNodeAvgExecTime(String nodeName) {
        return getNodeAverage(nodeName, Consts.METRICS_NODE_EXEC_DURATION, Search::timers,
                Timer::count, timer -> timer.totalTime(TimeUnit.MILLISECONDS));
    }

    private static double getNodeAvgDataCount(String nodeName) {
        return getNodeAverage(nodeName, Consts.METRICS_NODE_ROWS, Search::summaries,
                DistributionSummary::count, DistributionSummary::totalAmount);
    }

    private static <T> double getNodeAverage(String nodeName, String metricName,
            Function<Search, Collection<T>> findMeters, ToLongFunction<T> countOf, ToDoubleFunction<T> totalOf) {
        try {
            Tags tags = Tags.of("name", nodeName, "outcome", "success");
            Collection<T> meters = findMeters.apply(MetricsUtils.getCompositeMeterRegistry()
                    .find(metricName).tags(tags));
            long count = meters.stream().mapToLong(countOf).sum();
            double total = meters.stream().mapToDouble(totalOf).sum();
            return count > 0 ? total / count : -1;
        } catch (Exception e) {
            logger.debug("Failed to get {} average for node: {}", metricName, nodeName);
            return -1;
        }
    }
}
