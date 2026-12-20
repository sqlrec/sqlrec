package com.sqlrec.common.schema;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.sqlrec.common.internal.utils.MetricsUtils;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Per-table cache of rows indexed by normalized primary keys. */
final class KvTableCache {
    private final Cache<Object, List<Object[]>> rows;

    KvTableCache(int maxSize, long ttlSeconds) {
        rows = Caffeine.newBuilder()
                .maximumSize(maxSize)
                .expireAfterWrite(ttlSeconds, TimeUnit.SECONDS)
                .recordStats()
                .build();
    }

    void registerMetrics(String tableName) {
        MetricsUtils.registerTableCacheMetrics(tableName, rows);
    }

    Map<Object, List<Object[]>> getAllPresent(Set<Object> keys) {
        return new HashMap<>(rows.getAllPresent(keys));
    }

    Map<Object, List<Object[]>> getAll(Set<Object> keys, Function<Set<Object>, Map<Object, List<Object[]>>> load) {
        Map<Object, List<Object[]>> result = getAllPresent(keys);
        if (result.size() < keys.size()) {
            Set<Object> missing = new HashSet<>(keys);
            missing.removeAll(result.keySet());
            Map<Object, List<Object[]>> loaded = load.apply(missing);
            result.putAll(loaded);
            rows.putAll(loaded);
        }
        return result;
    }

    void invalidate(Object key) {
        rows.invalidate(key);
    }
}
