package com.sqlrec.udf.table;

import com.sqlrec.common.runtime.UnionLikeTableFunction;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.MergeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

public class WeightedMergeFunction implements UnionLikeTableFunction {

    public CacheTable evaluate(String primaryKey, String weights, Integer limit, CacheTable... tables) {
        checkArguments(weights, limit, tables);
        List<RelDataTypeField> fields = mergeSchemas(tables);
        boolean dedupEnabled = StringUtils.isNotEmpty(primaryKey);
        int primaryKeyIndex = resolvePrimaryKeyIndex(primaryKey, fields);
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive, got: " + limit);
        }
        int[] weightArray = parseWeights(weights, tables.length);

        List<Object[]> merged = MergeUtils.weightedMerge(
                weightArray,
                limit,
                dedupEnabled
                        ? row -> row[primaryKeyIndex]
                        : null,
                scanTables(tables)
        );
        return CacheTable.fromRows("weighted_merge_output", merged, fields);
    }

    private static void checkArguments(String weights, Integer limit, CacheTable[] tables) {
        if (tables == null || tables.length == 0) {
            throw new IllegalArgumentException("At least one table is required");
        }
        if (weights == null || weights.isEmpty()) {
            throw new IllegalArgumentException("weights cannot be null or empty");
        }
        if (limit == null) {
            throw new IllegalArgumentException("limit cannot be null");
        }
    }

    private static List<RelDataTypeField> mergeSchemas(CacheTable[] tables) {
        List<RelDataTypeField> fields = tables[0].getDataFields();
        for (int i = 1; i < tables.length; i++) {
            CacheTable table = tables[i];
            try {
                fields = DataTypeUtils.mergeTableNullability(fields, table.getDataFields());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Input table " + (i + 1) + " (" + table.getTableName()
                        + ") has an incompatible schema: " + e.getMessage(), e);
            }
        }
        return fields;
    }

    private static int resolvePrimaryKeyIndex(String primaryKey, List<RelDataTypeField> fields) {
        if (StringUtils.isEmpty(primaryKey)) {
            return -1;
        }
        int index = DataTypeUtils.findFieldIndex(fields, primaryKey.trim());
        if (index < 0) {
            throw new IllegalArgumentException("primaryKey field not found: " + primaryKey);
        }
        return index;
    }

    private static int[] parseWeights(String weights, int tableCount) {
        String[] weightParts = weights.split(",");
        if (weightParts.length != tableCount) {
            throw new IllegalArgumentException("Number of weights (" + weightParts.length
                    + ") must match number of tables (" + tableCount + ")");
        }

        int[] weightArray = new int[weightParts.length];
        for (int i = 0; i < weightParts.length; i++) {
            try {
                weightArray[i] = Integer.parseInt(weightParts[i].trim());
                if (weightArray[i] <= 0) {
                    throw new IllegalArgumentException("Weight must be positive, got: " + weightArray[i]);
                }
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid weight value: " + weightParts[i]);
            }
        }
        return weightArray;
    }

    private static Iterable<Object[]>[] scanTables(CacheTable[] tables) {
        @SuppressWarnings("unchecked")
        Iterable<Object[]>[] sources = new Iterable[tables.length];
        for (int i = 0; i < tables.length; i++) {
            Enumerable<Object[]> rows = tables[i].scan(null);
            sources[i] = rows == null ? Linq4j.emptyEnumerable() : rows;
        }
        return sources;
    }
}
