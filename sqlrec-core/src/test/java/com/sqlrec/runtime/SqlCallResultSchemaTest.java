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
    void onlyDynamicCallsRequireLikeAndStaticCallsKeepTheOriginalSchema() throws Exception {
        var child = compile("plain_child", "RETURN SELECT 1 AS id, 2 AS score");
        var caller = compile("plain_caller", "RETURN CALL plain_child()");
        assertEquals(child.getReturnDataFields(), caller.getReturnDataFields());
        assertFalse(caller.getReturnDataFields().getFirst().getType().isNullable());

        var failure = assertThrows(RuntimeException.class, () -> compile("missing_like",
                "RETURN CALL GET('callee', 'plain_child')()"));
        assertTrue(hasMessage(failure, "return data fields is null"));
    }

    @Test
    void likeRejectsSqlTargetsWithoutAResultBeforeExecution() throws Exception {
        compile("no_result", "SET 'child_ran' = 'true'", "RETURN");
        var failure = assertThrows(IllegalArgumentException.class, () -> compile("static_no_result",
                "CACHE TABLE template AS SELECT 1 AS id", "RETURN CALL no_result() LIKE template"));
        assertTrue(failure.getMessage().contains("return schema does not match LIKE"));

        var caller = compile("dynamic_no_result", "CACHE TABLE template AS SELECT 1 AS id",
                "RETURN CALL GET('callee', 'no_result')() LIKE template");
        var execution = context(CalciteSchemaFactory.createCalciteSchema());
        var error = assertThrows(RuntimeException.class, () -> caller.bind(execution));
        assertTrue(hasMessage(error, "return schema does not match LIKE"));
        assertNull(execution.getVariable("child_ran"));
    }

    @Test
    void staticReturnCallProjectsRowsAndExposesLikeFields() throws Exception {
        var template = compile("pair_template", "RETURN SELECT 1 AS left_id, 2 AS right_id");
        compile("wide_pair", "RETURN SELECT 20 AS right_id, 'extra' AS extra_col, 10 AS left_id");
        var caller = compile("static_pair", "RETURN CALL wide_pair() LIKE FUNCTION 'pair_template'");

        assertEquals(template.getReturnDataFields().stream().map(field -> field.getName()).toList(),
                caller.getReturnDataFields().stream().map(field -> field.getName()).toList());
        assertTrue(caller.getReturnDataFields().stream().allMatch(field -> field.getType().isNullable()));
        assertFalse(template.getReturnDataFields().getFirst().getType().isNullable());
        assertArrayEquals(new Object[]{10, 20}, caller.bind(context(CalciteSchemaFactory.createCalciteSchema())).single());
    }

    @Test
    void matchingLikeReusesRowsAndExposesTemplateColumnNames() throws Exception {
        compile("echo_labels", "DEFINE INPUT TABLE items(id INTEGER, title STRING)", "RETURN items");
        var caller = compile("label_caller",
                "CACHE TABLE seed_table AS SELECT 7 AS `ID`, 'abc' AS `TITLE`",
                "CACHE TABLE template AS SELECT 0 AS `Id`, 'x' AS `Title`",
                "RETURN CALL GET('callee', 'echo_labels')(seed_table) LIKE template");

        var schema = CalciteSchemaFactory.createCalciteSchema();
        var row = caller.bind(context(schema)).single();
        var source = (CacheTable) schema.getTable("seed_table", false).getTable();
        assertSame(source.scan(null).single(), row);
        assertArrayEquals(new Object[]{7, "abc"}, row);
        assertEquals(List.of("Id", "Title"), caller.getReturnDataFields().stream().map(f -> f.getName()).toList());
    }

    @Test
    void dynamicLikeProjectsEachTargetBeforeMergingPartitions() throws Exception {
        compile("reordered_pair", "DEFINE INPUT TABLE items(id INTEGER)",
                "RETURN SELECT id + 10 AS right_id, id AS left_id FROM items");
        compile("extended_pair", "DEFINE INPUT TABLE items(id INTEGER)",
                "RETURN SELECT id AS left_id, id + 20 AS right_id, 99 AS extra_id FROM items");
        var caller = compile("dynamic_pair",
                "CACHE TABLE seed_table AS SELECT 1 AS id UNION ALL SELECT 2",
                "CACHE TABLE template AS SELECT 1 AS left_id, 2 AS right_id",
                "CACHE TABLE output_table AS CALL GET('callee')(seed_table) LIKE template PARTITION BY seed_table SIZE 1",
                "RETURN output_table");

        for (boolean parallel : List.of(false, true)) {
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            for (String target : List.of("reordered_pair", "extended_pair")) {
                var execution = context(CalciteSchemaFactory.createCalciteSchema());
                execution.setVariable("callee", target);
                var rows = caller.bind(execution).toList();
                assertEquals(2, rows.size());
                int offset = target.equals("reordered_pair") ? 10 : 20;
                assertArrayEquals(new Object[]{1, 1 + offset}, rows.getFirst());
                assertArrayEquals(new Object[]{2, 2 + offset}, rows.getLast());
            }
        }
    }

    @Test
    void dynamicInputIsValidatedEvenWhenNoPartitionsWillRun() throws Exception {
        compile("requires_bigint", "DEFINE INPUT TABLE items(id BIGINT)", "RETURN SELECT 1 AS id");
        var caller = compile("empty_partition_caller",
                "CACHE TABLE seed_table AS SELECT 1 AS id LIMIT 0",
                "RETURN CALL GET('callee', 'requires_bigint')(seed_table) LIKE seed_table PARTITION BY seed_table SIZE 1");

        var execution = context(CalciteSchemaFactory.createCalciteSchema());
        var error = assertThrows(RuntimeException.class, () -> caller.bind(execution));
        assertTrue(hasMessage(error, "BIGINT"), error.toString());
        assertTrue(hasMessage(error, "INTEGER"), error.toString());
    }

    @Test
    void inputsAndLikeOutputsBothRejectDecimalPrecisionMismatch() throws Exception {
        compile("amount_echo", "DEFINE INPUT TABLE items(amount DECIMAL(12,4))", "RETURN items");
        compile("wide_amount_echo", "DEFINE INPUT TABLE items(amount DECIMAL(18,4))", "RETURN items");
        var inputError = assertThrows(IllegalArgumentException.class, () -> compile("invalid_amount_input",
                "DEFINE INPUT TABLE source_items(amount DECIMAL(18,4))",
                "RETURN CALL amount_echo(source_items)"));
        var outputError = assertThrows(IllegalArgumentException.class, () -> compile("invalid_amount_output",
                "DEFINE INPUT TABLE source_items(amount DECIMAL(18,4))",
                "RETURN CALL wide_amount_echo(source_items) LIKE FUNCTION 'amount_echo'"));

        assertTrue(inputError.getMessage().contains("DECIMAL"));
        assertTrue(outputError.getMessage().contains("return schema does not match LIKE"));
        assertEquals(inputError.getMessage(), outputError.getCause().getMessage());
    }

    @Test
    void incompatibleDynamicResultsFailBeforeExecutingTheChild() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            // The child changes a variable if it runs. Schema errors must be detected first.
            for (String result : List.of(
                    "10 AS left_id, 30 AS extra_id",
                    "20 AS right_id, 'bad' AS left_id",
                    "20 AS right_id, CAST(10 AS BIGINT) AS left_id")) {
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
        compile("static_schema_child", "RETURN SELECT 20 AS right_id");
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
            for (String like : List.of("LIKE seed_table", "LIKE FUNCTION 'schema_echo'")) {
                SqlFunctionBindable parent = compile("schema_matching",
                        "CACHE TABLE seed_table AS SELECT 7 AS id",
                        "CACHE TABLE output_table AS CALL GET('callee', 'schema_echo')(seed_table) "
                                + like + " PARTITION BY seed_table SIZE 1", "RETURN output_table");
                SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
                CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
                assertArrayEquals(new Object[]{7}, parent.bind(context(schema)).toList().getFirst());
            }
        }
    }

    @Test
    void nonNullLikeTemplatesPreserveNullChecksAndDefaults() throws Exception {
        compile("nonnull_template", "RETURN SELECT 1 AS id");
        compile("nullable_child", "RETURN SELECT 99 AS extra_col, CAST(NULL AS INTEGER) AS id");
        for (String call : List.of("nullable_child() LIKE FUNCTION 'nonnull_template'",
                "GET('callee', 'nullable_child')() LIKE template")) {
            var parent = compile("nullable_caller",
                    "CACHE TABLE template AS SELECT 1 AS id",
                    "CACHE TABLE output_table AS CALL " + call,
                    "RETURN SELECT id IS NULL AS missing, COALESCE(id, 42) AS fallback_id FROM output_table");
            for (boolean parallel : List.of(false, true)) {
                SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
                var execution = context(CalciteSchemaFactory.createCalciteSchema());
                assertArrayEquals(new Object[]{true, 42}, parent.bind(execution).single());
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
