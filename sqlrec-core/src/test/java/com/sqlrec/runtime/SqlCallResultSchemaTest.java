package com.sqlrec.runtime;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.SqlFunctionCache;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.ConcurrentCalciteSchema;
import com.sqlrec.schema.JavaFunctionUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.*;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SqlCallResultSchemaTest {
    private boolean originalParallelism;

    @BeforeEach void setUp() {
        originalParallelism = SqlRecConfigs.PARALLELISM_EXEC.getDefaultValue();
        SqlFunctionCache.invalidateAll();
        CalciteSchemaFactory.setGlobalSchema(ConcurrentCalciteSchema.createRootSchema());
        JavaFunctionUtils.setSkipHmsQuery(true);
    }
    @AfterEach void tearDown() {
        SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(originalParallelism);
        SqlFunctionCache.invalidateAll();
        CalciteSchemaFactory.setGlobalSchema(null);
        JavaFunctionUtils.setSkipHmsQuery(false);
    }

    @Test
    void callsRejectMissingInputTablesDuringCompilation() throws Exception {
        compile("result_shape", "RETURN SELECT 1 AS id");
        compile("echo_input", "DEFINE INPUT TABLE items(id INT)", "RETURN items");
        for (String call : List.of(
                "echo_input(missing_input)",
                "shuffle(missing_input)",
                "shuffle(missing_input) LIKE template",
                "shuffle(missing_input) LIKE FUNCTION 'result_shape'",
                "GET('target')(missing_input) LIKE template")) {
            var error = assertThrows(IllegalArgumentException.class, () -> compile("missing_input_caller",
                    "CACHE TABLE template AS SELECT 1 AS id",
                    "RETURN CALL " + call));
            assertEquals("function input table not found: missing_input", error.getMessage());
        }
    }

    @Test
    void rejectsBoxedVoidWithLikeForStaticAndDynamicCalls() throws Exception {
        var error = assertThrows(IllegalArgumentException.class, () -> compile("static_void_call",
                "CACHE TABLE template AS SELECT 1 AS id",
                "CACHE TABLE output_table AS CALL sleep(1) LIKE template",
                "RETURN output_table"));
        assertTrue(error.getMessage().contains("cannot use LIKE"));

        compile("result_shape", "RETURN SELECT 1 AS id");
        var caller = compile("dynamic_void_call",
                "RETURN CALL GET('target', 'sleep')(1) LIKE FUNCTION 'result_shape'");
        var failure = assertThrows(RuntimeException.class,
                () -> caller.bind(context(CalciteSchemaFactory.createCalciteSchema())));
        assertTrue(hasMessage(failure, "cannot use LIKE"), failure.toString());
    }

    @Test
    void rejectsLikeFunctionWithoutAResultSchema() throws Exception {
        compile("empty_template", "RETURN");
        var error = assertThrows(IllegalArgumentException.class, () -> compile("invalid_template",
                "CALL sleep(1) LIKE FUNCTION 'empty_template'", "RETURN"));
        assertTrue(error.getMessage().contains("empty_template"));
    }

    @Test
    void incompatibleDynamicResultsFailBeforeExecutingTheChild() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            // The child changes a variable if it runs. Schema errors must be detected first.
            for (String result : List.of(
                    "20 AS right_id, 10 AS left_id", // reordered
                    "10 AS left_id",                // missing column
                    "10 AS left_id, 20 AS right_id, 30 AS extra_id",
                    "'bad' AS left_id, 20 AS right_id",
                    "CAST(NULL AS INTEGER) AS left_id, 20 AS right_id")) {
                compile("schema_child", "SET 'child_ran' = 'true'", "RETURN SELECT " + result);
                SqlFunctionBindable parent = compile("schema_parent",
                        "CACHE TABLE template AS SELECT 1 AS left_id, 2 AS right_id",
                        "CACHE TABLE output_table AS CALL GET('callee', 'schema_child')() LIKE template",
                        "RETURN output_table");
                CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
                ExecuteContextImpl context = context(schema);
                SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
                RuntimeException failure = assertThrows(RuntimeException.class,
                        () -> parent.bind(context));
                assertTrue(hasMessage(failure, "return schema does not match LIKE"), failure.toString());
                assertNull(context.getVariable("child_ran"));
            }
        }
    }

    @Test void staticLikeIsAlsoCheckedDuringCompilation() throws Exception {
        compile("static_schema_child", "RETURN SELECT 20 AS right_id, 10 AS left_id");
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> compile("static_schema_parent",
                        "CACHE TABLE template AS SELECT 1 AS left_id, 2 AS right_id",
                        "CACHE TABLE output_table AS CALL static_schema_child() LIKE template", "RETURN output_table"));
        assertTrue(failure.getMessage().contains("return schema does not match LIKE"));
    }

    @Test
    void directEntryDetectsRecursionBeforeReenteringTheRoot() throws Exception {
        var root = compile("entry_a", "CACHE TABLE template AS SELECT 1 AS id",
                "RETURN CALL GET('target', 'entry_b')() LIKE template");
        compile("entry_b", "RETURN CALL entry_a()");

        for (boolean parallel : List.of(false, true)) {
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            var schema = CalciteSchemaFactory.createCalciteSchema();
            var failure = assertThrows(RuntimeException.class,
                    () -> ProxyAllBindable.wrap(root).bind(context(schema)));
            assertTrue(hasMessage(failure, "Circular dependency detected: entry_a in stack: entry_a->entry_b"),
                    () -> ExceptionUtils.getRootCauseMessage(failure));
        }
    }

    @Test
    void dynamicRecursionWithMatchingLikeStillReportsCircularDependency() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            compile("recursive_schema",
                    "CACHE TABLE template AS SELECT 1 AS id",
                    "CALL GET('callee', 'recursive_schema')() LIKE template",
                    "RETURN template");
            SqlFunctionBindable caller = compile("recursive_schema_caller", "RETURN CALL recursive_schema()");
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);

            CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
            RuntimeException failure = assertThrows(RuntimeException.class,
                    () -> caller.bind(context(schema)));
            assertTrue(hasMessage(failure, "Circular dependency detected: recursive_schema"),
                    () -> failure.toString());
        }
    }

    @Test
    void matchingResultsWorkWithTableFunctionAndPartitionLike() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            compile("schema_echo", "DEFINE INPUT TABLE input_table(id integer)", "RETURN input_table");
            for (String like : List.of("LIKE nullable_template", "LIKE FUNCTION 'schema_echo'")) {
                SqlFunctionBindable parent = compile("schema_matching",
                        "CACHE TABLE seed_table AS SELECT 7 AS id",
                        "CACHE TABLE nullable_template AS SELECT CAST(NULL AS INTEGER) AS id",
                        "CACHE TABLE output_table AS CALL GET('callee', 'schema_echo')(seed_table) "
                                + like + " PARTITION BY seed_table SIZE 1", "RETURN output_table");
                SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
                CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
                assertArrayEquals(new Object[]{7}, parent.bind(context(schema)).toList().getFirst());
            }
        }
    }

    @Test
    void nullableLikeAcceptsNonNullResults() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            compile("nonnull_schema_child", "RETURN SELECT 7 AS id");
            SqlFunctionBindable parent = compile("nullable_schema_parent",
                    "CACHE TABLE template AS SELECT CAST(NULL AS INTEGER) AS id",
                    "CACHE TABLE output_table AS CALL GET('callee', 'nonnull_schema_child')() LIKE template",
                    "RETURN SELECT id IS NULL AS missing, id + 1 AS next_id FROM output_table");
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
            assertArrayEquals(new Object[]{false, 8}, parent.bind(context(schema)).toList().getFirst());
        }
    }

    @Test
    void preservesNestedInputAndReturnTypesWithLikeInBothExecutionModes() throws Exception {
        var populated = new Object[]{1, Arrays.asList(new BigDecimal("12.3400"), null),
                Map.of("hits", List.of(9007199254740993L))};
        var empty = new Object[]{2, null, null};
        registerFixtures(Map.of("nested_input", nestedFixture("nested_input", "DECIMAL(12,4)", "BIGINT",
                List.of(populated, empty))));
        compile("nested_echo",
                "DEFINE INPUT TABLE input_table(id INTEGER, amounts ARRAY<DECIMAL(12,4)>, "
                        + "buckets MAP<VARCHAR, ARRAY<BIGINT>>)",
                "RETURN input_table");
        SqlFunctionBindable parent = compile("nested_caller",
                "CACHE TABLE seed_table AS SELECT * FROM nested_input",
                "CACHE TABLE output_table AS CALL GET('callee', 'nested_echo')(seed_table) "
                        + "LIKE FUNCTION 'nested_echo' PARTITION BY seed_table SIZE 1",
                "RETURN SELECT * FROM output_table ORDER BY id");
        var fields = parent.getReturnDataFields();
        var amount = fields.get(1).getType().getComponentType();
        assertEquals(SqlTypeName.DECIMAL, amount.getSqlTypeName());
        assertEquals(12, amount.getPrecision());
        assertEquals(4, amount.getScale());
        assertEquals(SqlTypeName.BIGINT, fields.get(2).getType().getValueType().getComponentType().getSqlTypeName());

        for (boolean parallel : List.of(false, true)) {
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
            List<Object[]> rows = parent.bind(context(schema)).toList();
            assertEquals(2, rows.size());
            assertArrayEquals(populated, rows.getFirst());
            assertArrayEquals(empty, rows.getLast());
        }
    }

    @Test
    @SilenceLoggers(PartitionExecutor.class)
    void serialSqlFunctionRespectsPartitionFailurePolicy() throws Exception {
        assertPartitionFailureMatrix(false);
    }

    @Test
    @SilenceLoggers(PartitionExecutor.class)
    void parallelSqlFunctionRespectsPartitionFailurePolicy() throws Exception {
        assertPartitionFailureMatrix(true);
    }

    private void assertPartitionFailureMatrix(boolean parallel) throws Exception {
        SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
        compile("partition_checked_child",
                "DEFINE INPUT TABLE partition_input(id INTEGER, should_fail BOOLEAN)",
                "CACHE TABLE partition_private AS SELECT id, should_fail FROM partition_input",
                "ASSERT SELECT COUNT(*) = 0 AS partition_ok FROM partition_private WHERE should_fail",
                "RETURN SELECT id FROM partition_private");
        var caller = compile("partition_checked_caller",
                "DEFINE INPUT TABLE seed_table(id INTEGER, should_fail BOOLEAN)",
                "CACHE TABLE partition_output AS CALL partition_checked_child(seed_table) "
                        + "LIKE FUNCTION 'partition_checked_child' PARTITION BY seed_table SIZE 1",
                "CACHE TABLE dependent_output AS SELECT id + 100 AS id FROM partition_output",
                "RETURN SELECT id FROM dependent_output ORDER BY id");

        for (var failures : PartitionFailures.values()) {
            assertAll(failures.name(),
                    () -> assertPartitionResults(caller, failures, false),
                    () -> assertPartitionResults(caller, failures, true));
        }
    }

    private void assertPartitionResults(SqlFunctionBindable caller, PartitionFailures failures, boolean ignoreFailures) {
        var schema = CalciteSchemaFactory.createCalciteSchema();
        var execution = context(schema);
        execution.setVariable(SqlRecConfigs.IGNORE_PARTITION_EXCEPTION.getKey(), Boolean.toString(ignoreFailures));
        var inputs = List.of(new Object[]{1, failures == PartitionFailures.ALL},
                new Object[]{2, failures != PartitionFailures.NONE},
                new Object[]{3, failures == PartitionFailures.ALL});
        var fields = List.of(DataTypeUtils.getRelDataTypeField("id", 0, "INTEGER"),
                DataTypeUtils.getRelDataTypeField("should_fail", 1, "BOOLEAN"));
        schema.add("seed_table", new CacheTable("seed_table", Linq4j.asEnumerable(inputs), fields));

        String policy = ignoreFailures ? "ignore failed partitions" : "strict";
        if (failures == PartitionFailures.ALL || failures == PartitionFailures.SOME && !ignoreFailures) {
            var failure = assertThrows(RuntimeException.class, () -> caller.bind(execution).toList(), policy);
            String message = ignoreFailures ? "All 3 partition executions failed" : "Partition execution failed";
            assertTrue(hasMessage(failure, message), failure::toString);
            assertTrue(hasMessage(failure, "column 'partition_ok'"), failure::toString);
            assertNull(schema.getTable("partition_output", false), policy);
            assertNull(schema.getTable("dependent_output", false), policy);
        } else {
            List<Integer> ids = failures == PartitionFailures.NONE ? List.of(1, 2, 3) : List.of(1, 3);
            var result = caller.bind(execution).toList();
            assertEquals(ids.stream().map(id -> id + 100).toList(),
                    result.stream().map(row -> row[0]).toList(), policy);
            var published = (CacheTable) schema.getTable("partition_output", false).getTable();
            assertEquals(ids, published.scan(null).toList().stream().map(row -> row[0]).sorted().toList(), policy);
        }
        assertNull(schema.getTable("partition_private", false), policy);
        assertFalse(execution.isCancelled(), policy);
    }

    private enum PartitionFailures { NONE, SOME, ALL }

    @Test
    void rejectsMismatchedNestedLikeTypesBeforeExecutingTheChild() throws Exception {
        List<Object[]> rows = List.<Object[]>of(new Object[]{1, null, null});
        registerFixtures(Map.of(
                "expected_types", nestedFixture("expected_types", "DECIMAL(12,4)", "BIGINT", rows),
                "wrong_array", nestedFixture("wrong_array", "INTEGER", "BIGINT", rows),
                "wrong_map", nestedFixture("wrong_map", "DECIMAL(12,4)", "INTEGER", rows)));
        compile("nested_expected", "RETURN SELECT * FROM expected_types");
        SqlFunctionBindable parent = compile("nested_mismatched_caller",
                "CACHE TABLE output_table AS CALL GET('callee')() LIKE FUNCTION 'nested_expected'",
                "RETURN output_table");
        for (String table : List.of("wrong_array", "wrong_map")) {
            compile("nested_mismatch", "SET 'child_ran' = 'true'", "RETURN SELECT * FROM " + table);
            for (boolean parallel : List.of(false, true)) {
                SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
                CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
                ExecuteContextImpl execution = context(schema);
                execution.setVariable("callee", "nested_mismatch");
                RuntimeException failure = assertThrows(RuntimeException.class, () -> parent.bind(execution));
                assertTrue(hasMessage(failure, "return schema does not match LIKE"), failure.toString());
                assertNull(execution.getVariable("child_ran"));
            }
        }
    }

    private static CacheTable nestedFixture(String name, String arrayElement, String mapElement, List<Object[]> rows) {
        return new CacheTable(name, Linq4j.asEnumerable(rows), List.of(
                DataTypeUtils.getRelDataTypeField("id", 0, "INTEGER"),
                DataTypeUtils.getRelDataTypeField("amounts", 1, "ARRAY<" + arrayElement + ">"),
                DataTypeUtils.getRelDataTypeField("buckets", 2, "MAP<VARCHAR, ARRAY<" + mapElement + ">>")));
    }

    private static void registerFixtures(Map<String, Table> tables) {
        CalciteSchema schema = ConcurrentCalciteSchema.createRootSchema();
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return tables;
            }
        });
        CalciteSchemaFactory.setGlobalSchema(schema);
    }

    @Test
    void dynamicRankerCanMatchALikeFunctionWithAnUnselectedSortKey() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            compile("sorted_ranker", "DEFINE INPUT TABLE items(id integer, score integer)",
                    "RETURN SELECT id FROM items ORDER BY score DESC");
            compile("fallback_ranker", "DEFINE INPUT TABLE items(id integer, score integer)",
                    "RETURN SELECT id FROM items");
            SqlFunctionBindable parent = compile("ranker_parent",
                    "CACHE TABLE seed_table AS SELECT 1 AS id, 10 AS score UNION ALL SELECT 2, 20",
                    "CACHE TABLE output_table AS CALL GET('ranker')(seed_table) LIKE FUNCTION 'sorted_ranker'",
                    "RETURN output_table");
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);

            for (String ranker : List.of("sorted_ranker", "fallback_ranker")) {
                CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
                ExecuteContextImpl context = context(schema);
                context.setVariable("ranker", ranker);
                List<Object[]> rows = parent.bind(context).toList();
                assertEquals(1, parent.getReturnDataFields().size());
                assertEquals(2, rows.size());
                boolean sorted = ranker.equals("sorted_ranker");
                assertArrayEquals(new Object[]{sorted ? 2 : 1}, rows.get(0));
                assertArrayEquals(new Object[]{sorted ? 1 : 2}, rows.get(1));
            }
        }
    }

    private ExecuteContextImpl context(CalciteSchema schema) {
        ExecuteContextImpl context = new ExecuteContextImpl(schema);
        context.setVariable(SqlRecConfigs.IGNORE_UNION_EXCEPTION.getKey(), "false");
        return context;
    }
    private boolean hasMessage(Throwable failure, String message) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null && cause.getMessage().contains(message)) return true;
        }
        return false;
    }
    private SqlFunctionBindable compile(String name, String... body) throws Exception {
        List<String> statements = new ArrayList<>();
        statements.add("CREATE SQL FUNCTION " + name);
        statements.addAll(List.of(body));
        return new CompileManager().compileSqlFunction(name, statements);
    }
}
