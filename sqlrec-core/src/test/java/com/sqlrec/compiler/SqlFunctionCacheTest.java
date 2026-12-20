package com.sqlrec.compiler;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.utils.CacheUtils;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Ticker;
import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.db.local.InMemoryStoreAccess;
import com.sqlrec.db.local.LocalHdfsAccess;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertSame;

class SqlFunctionCacheTest {
    private MetadataAccess savedMetadataAccess;
    private MetadataAccess metadataAccess;

    @BeforeEach
    void setUp() throws Exception {
        savedMetadataAccess = (MetadataAccess) getMetadataAccessField().get(null);
        metadataAccess = new MetadataAccess(
                new SqlFileSchemaAccess(new ArrayList<>(), new ArrayList<>()),
                new InMemoryStoreAccess(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()),
                new LocalHdfsAccess()
        );
        getMetadataAccessField().set(null, metadataAccess);

        CalciteSchema globalSchema = CalciteSchema.createRootSchema(false);
        globalSchema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return Collections.emptyMap();
            }
        });
        CalciteSchemaFactory.setGlobalSchema(globalSchema);
        JavaFunctionUtils.setSkipHmsQuery(true);
    }

    @AfterEach
    void tearDown() throws Exception {
        CalciteSchemaFactory.setGlobalSchema(null);
        JavaFunctionUtils.setSkipHmsQuery(false);
        getMetadataAccessField().set(null, savedMetadataAccess);
    }

    @Test
    void lookupDistinguishesMissingDefinitionsFromBrokenDependencies() throws Exception {
        var manager = new CompileManager(newRefreshCache(new ManualTicker(), Runnable::run));
        assertNull(manager.findSqlFunction("child_fn"));
        putFunction("parent_fn", List.of("create sql function parent_fn", "return call child_fn()"));

        var failure = assertThrows(IllegalArgumentException.class, () -> manager.findSqlFunction("parent_fn"));
        assertEquals("SQL function not found: child_fn", failure.getMessage());

        putFunction("child_fn", 1);
        assertSame(manager.findSqlFunction("PARENT_FN"), manager.requireSqlFunction("parent_fn"));
    }

    @Test
    void missingLikeTemplateFailsEvenWhenTheCalleeExists() {
        var manager = new CompileManager(newRefreshCache(new ManualTicker(), Runnable::run));
        putFunction("child_fn", 1);
        putFunction("parent_fn", List.of("create sql function parent_fn",
                "return call child_fn() like function 'missing_template'"));

        var failure = assertThrows(IllegalArgumentException.class, () -> manager.findSqlFunction("parent_fn"));
        assertEquals("SQL function not found: missing_template", failure.getMessage());
    }

    @Test
    void refreshReturnsCurrentValueThenReplacesItAndRecordsMetrics() throws Exception {
        putFunction("refresh_me", 1);
        ManualTicker ticker = new ManualTicker();
        QueuedExecutor executor = new QueuedExecutor();
        Cache<String, SqlFunctionBindable> cache = newRefreshCache(ticker, executor);
        CompileManager manager = new CompileManager(cache);
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        MetricsUtils.getCompositeMeterRegistry().add(metrics);
        try {
            SqlFunctionBindable original = manager.requireSqlFunction("refresh_me");
            executor.runAll();
            putFunction("refresh_me", 2);
            ticker.advance(Duration.ofMillis(1100));

            assertSame(original, manager.requireSqlFunction("REFRESH_ME"));
            assertEquals(1, executor.size());

            executor.runAll();
            SqlFunctionBindable refreshed = manager.requireSqlFunction("refresh_me");
            assertNotSame(original, refreshed);
            assertEquals(2, executeScalar(refreshed));

            Timer duration = metrics.find(Consts.METRICS_FUNCTION_UPDATE_DURATION)
                    .tag("outcome", "success")
                    .timer();
            assertEquals(1, duration.count());
        } finally {
            MetricsUtils.getCompositeMeterRegistry().remove(metrics);
        }
    }

    @Test
    void refreshCompilesDependenciesInAnIsolatedTemporaryCache() throws Exception {
        putFunction("child", 1);
        putFunction("parent", List.of(
                "create sql function parent",
                "cache table output as call child()",
                "return output"
        ));
        ManualTicker ticker = new ManualTicker();
        QueuedExecutor executor = new QueuedExecutor();
        Cache<String, SqlFunctionBindable> cache = newRefreshCache(ticker, executor);
        CompileManager manager = new CompileManager(cache);

        SqlFunctionBindable originalParent = manager.requireSqlFunction("parent");
        executor.runAll();
        assertEquals(1, executeScalar(originalParent));
        putFunction("child", 2);
        ticker.advance(Duration.ofMillis(1100));

        assertSame(originalParent, manager.requireSqlFunction("parent"));
        executor.runAll();

        SqlFunctionBindable refreshedParent = manager.requireSqlFunction("parent");
        assertNotSame(originalParent, refreshedParent);
        assertEquals(2, executeScalar(refreshedParent));
    }

    @Test
    void refreshEvictsDeletedFunction() throws Exception {
        putFunction("deleted", 1);
        ManualTicker ticker = new ManualTicker();
        QueuedExecutor executor = new QueuedExecutor();
        Cache<String, SqlFunctionBindable> cache = newRefreshCache(ticker, executor);
        CompileManager manager = new CompileManager(cache);

        SqlFunctionBindable original = manager.requireSqlFunction("deleted");
        executor.runAll();
        metadataAccess.deleteSqlFunction("deleted");
        ticker.advance(Duration.ofMillis(1100));

        assertSame(original, manager.requireSqlFunction("deleted"));
        executor.runAll();

        assertNull(cache.getIfPresent("deleted"));
        assertNull(manager.findSqlFunction("DELETED"));
        var failure = assertThrows(IllegalArgumentException.class, () -> manager.requireSqlFunction("DELETED"));
        assertEquals("SQL function not found: deleted", failure.getMessage());
    }

    @Test
    @SilenceLoggers(CacheUtils.class)
    void failedRefreshKeepsOldValueAndRecordsFailure() throws Exception {
        putFunction("invalid", 1);
        ManualTicker ticker = new ManualTicker();
        QueuedExecutor executor = new QueuedExecutor();
        Cache<String, SqlFunctionBindable> cache = newRefreshCache(ticker, executor);
        CompileManager manager = new CompileManager(cache);
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        MetricsUtils.getCompositeMeterRegistry().add(metrics);
        try {
            SqlFunctionBindable original = manager.requireSqlFunction("invalid");
            executor.runAll();
            putFunction("invalid", List.of("not valid SQL"));
            ticker.advance(Duration.ofMillis(1100));

            assertSame(original, manager.requireSqlFunction("invalid"));
            executor.runAll();
            assertSame(original, cache.getIfPresent("invalid"));

            ticker.advance(Duration.ofMillis(500));
            assertSame(original, manager.requireSqlFunction("invalid"));
            assertEquals(0, executor.size());

            ticker.advance(Duration.ofMillis(600));
            assertSame(original, manager.requireSqlFunction("invalid"));
            assertEquals(1, executor.size());

            Timer duration = metrics.find(Consts.METRICS_FUNCTION_UPDATE_DURATION)
                    .tag("outcome", "error")
                    .timer();
            assertEquals(1, duration.count());
        } finally {
            MetricsUtils.getCompositeMeterRegistry().remove(metrics);
        }
    }

    @Test
    void fileSystemMetadataUsesNonExpiringNonLoadingCache() throws Exception {
        ManualTicker ticker = new ManualTicker();
        Cache<String, SqlFunctionBindable> cache = SqlFunctionCache.createCache(
                true, 1, TimeUnit.NANOSECONDS, Runnable::run, ticker);
        SqlFunctionBindable bindable = new CompileManager(cache).compileSqlFunction(
                "cached_function", List.of("create sql function cached_function", "return"));

        ticker.advance(Duration.ofDays(365));
        cache.cleanUp();

        assertFalse(cache instanceof LoadingCache);
        assertSame(bindable, cache.getIfPresent("cached_function"));
    }

    private Cache<String, SqlFunctionBindable> newRefreshCache(
            ManualTicker ticker,
            Executor executor
    ) {
        Cache<String, SqlFunctionBindable> cache = SqlFunctionCache.createCache(
                false, 1, TimeUnit.SECONDS, executor, ticker);
        assertInstanceOf(LoadingCache.class, cache);
        return cache;
    }

    private void putFunction(String name, int value) {
        putFunction(name, List.of(
                "create sql function " + name,
                "cache table output as select " + value + " as a",
                "return output"
        ));
    }

    private void putFunction(String name, List<String> sqlList) {
        SqlFunction function = new SqlFunction();
        function.setName(name);
        function.setSqlList(JsonUtils.toJson(sqlList));
        function.setCreatedAt(System.currentTimeMillis());
        function.setUpdatedAt(System.currentTimeMillis());
        metadataAccess.upsertSqlFunction(function);
    }

    private int executeScalar(SqlFunctionBindable bindable) {
        CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
        Enumerable<Object[]> result = bindable.bind(new ExecuteContextImpl(schema));
        return ((Number) result.toList().getFirst()[0]).intValue();
    }

    private static Field getMetadataAccessField() throws Exception {
        Field field = MetadataAccessFactory.class.getDeclaredField("instance");
        field.setAccessible(true);
        return field;
    }

    private static final class ManualTicker implements Ticker {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long read() {
            return nanos.get();
        }

        void advance(Duration duration) {
            nanos.addAndGet(duration.toNanos());
        }
    }

    private static final class QueuedExecutor implements Executor {
        private final Queue<Runnable> tasks = new ArrayDeque<>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        int size() {
            return tasks.size();
        }

        void runAll() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
        }
    }
}
