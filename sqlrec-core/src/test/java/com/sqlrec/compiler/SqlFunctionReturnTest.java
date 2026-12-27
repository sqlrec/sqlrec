package com.sqlrec.compiler;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlFunctionReturnTest {

    private CalciteSchema schema;
    private boolean originalParallelism;

    @BeforeEach
    void setUp() {
        SqlFunctionCache.invalidateAll();
        schema = CalciteSchema.createRootSchema(false);
        CalciteSchemaFactory.setGlobalSchema(schema);
        JavaFunctionUtils.setSkipHmsQuery(true);
        originalParallelism = SqlRecConfigs.PARALLELISM_EXEC.getDefaultValue();
    }

    @AfterEach
    void tearDown() {
        SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(originalParallelism);
        SqlFunctionCache.invalidateAll();
        CalciteSchemaFactory.setGlobalSchema(null);
        JavaFunctionUtils.setSkipHmsQuery(false);
    }

    @Test
    void executesEmptyReturn() throws Exception {
        SqlFunctionBindable function = compile("return_empty", "RETURN");

        Enumerable<Object[]> result = function.bind(new ExecuteContextImpl(schema));

        assertNull(result);
        assertNull(function.getReturnDataFields());
    }

    @Test
    void executesReturnSelect() throws Exception {
        SqlFunctionBindable function = compile(
                "return_select",
                "RETURN SELECT 1 AS id, 'ok' AS name"
        );

        List<Object[]> rows = function.bind(new ExecuteContextImpl(schema)).toList();

        assertEquals(1, rows.size());
        assertEquals(1, rows.get(0)[0]);
        assertEquals("ok", rows.get(0)[1]);
        assertEquals(List.of("id", "name"), function.getReturnDataFields().stream()
                .map(field -> field.getName().toLowerCase())
                .toList());
    }

    @Test
    void executesReturnTable() throws Exception {
        SqlFunctionBindable function = compile(
                "return_table",
                "CACHE TABLE result_table AS SELECT 3 AS id UNION ALL SELECT 4 AS id",
                "RETURN result_table"
        );

        List<Integer> values = function.bind(new ExecuteContextImpl(schema))
                .select(row -> (Integer) row[0])
                .toList();

        assertEquals(List.of(3, 4), values);
    }

    @Test
    void executesReturnCallAndTracksSqlFunctionDependency() throws Exception {
        var child = compile("return_child", "RETURN SELECT 7 AS id");
        SqlFunctionBindable parent = compile(
                "return_parent",
                "RETURN CALL return_child()"
        );

        assertEquals(7, parent.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
        assertEquals(List.of(child), parent.directCallees());
        assertEquals("return_child", parent.dependencyPaths().get("return_child"));
    }

    @Test
    void nestedFunctionReturnDoesNotTerminateCallingFunction() throws Exception {
        compile("isolation_child", "RETURN SELECT 1 AS id");
        SqlFunctionBindable parent = compile(
                "isolation_parent",
                "CALL isolation_child()",
                "RETURN SELECT 2 AS id"
        );

        assertEquals(2, parent.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
    }

    @Test
    void returnSelectCanReadAFunctionInput() throws Exception {
        new CompileManager().compileSqlFunction("return_input", List.of(
                "CREATE SQL FUNCTION return_input",
                "DEFINE INPUT TABLE input1(id integer)",
                "RETURN SELECT id + 1 AS id FROM input1"
        ));

        new SqlTestCase(
                "CACHE TABLE input_data AS SELECT 5 AS id",
                List.<Object[]>of(new Object[]{"input_data", 1L})
        ).test(schema);
        new SqlTestCase(
                "CALL return_input(input_data)",
                List.<Object[]>of(new Object[]{6})
        ).test(schema);
    }

    @Test
    void declaredAndInheritedInputStringsHaveUnboundedVarcharType() throws Exception {
        schema.add("string_source", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("label", SqlTypeName.CHAR, 4).build();
            }
        });
        var compiler = new FunctionCompiler(schema, new CompileManager());
        compiler.compileAllSql(List.of("CREATE SQL FUNCTION string_inputs",
                "DEFINE INPUT TABLE candidates(a STRING, b VARCHAR(32), c CHAR(4), d TEXT)",
                "DEFINE INPUT TABLE inherited_labels LIKE string_source",
                "RETURN candidates"));
        for (var input : compiler.getFunctionBindable().getInputTables()) {
            for (var field : input.fields()) {
                assertEquals(SqlTypeName.VARCHAR, field.getType().getSqlTypeName());
                assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, field.getType().getPrecision());
            }
        }
    }

    @Test
    void collectionInputsRespectDefaultAndExplicitElementNullability() throws Exception {
        var function = compile("collection_inputs",
                "DEFINE INPUT TABLE items(amounts ARRAY<DECIMAL(12,4)>, ids ARRAY<INT NOT NULL>, "
                        + "groups_by_id MAP<INT, ARRAY<BIGINT>>, labels MULTISET<STRING>)",
                "RETURN items");
        var fields = function.getInputTables().getFirst().fields();
        assertTrue(fields.get(0).getType().getComponentType().isNullable());
        assertFalse(fields.get(1).getType().getComponentType().isNullable());
        assertTrue(fields.get(2).getType().getValueType().getComponentType().isNullable());
        assertTrue(fields.get(3).getType().getComponentType().isNullable());
    }

    @Test
    void declaredInputColumnsSupportNullChecksAndDefaults() throws Exception {
        SqlFunctionBindable function = compile(
                "nullable_input",
                "DEFINE INPUT TABLE candidates(id INT)",
                "RETURN SELECT id IS NULL AS missing_id, COALESCE(id, 99) AS normalized_id"
                        + " FROM candidates ORDER BY normalized_id"
        );
        var fields = function.getInputTables().getFirst().fields();
        List<Map<String, Object>> input = List.of(Collections.singletonMap("id", null), Map.of(), Map.of("id", 7));
        var rows = RowTransformUtils.convertDataToEnumerable(input, fields);
        schema.add("candidates", new CacheTable("candidates", rows, fields));

        List<Object[]> result = function.bind(new ExecuteContextImpl(schema)).toList();

        assertEquals(3, result.size());
        assertArrayEquals(new Object[]{false, 7}, result.get(0));
        assertArrayEquals(new Object[]{true, 99}, result.get(1));
        assertArrayEquals(new Object[]{true, 99}, result.get(2));
    }

    @Test
    void rejectsDeclaredAndInheritedRowFieldsInFunctionInputs() {
        schema.add("row_source", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory factory) {
                RelDataType nested = factory.builder().add("id", SqlTypeName.INTEGER).build();
                return factory.builder().add("payload", nested).build();
            }
        });
        for (String input : List.of("DEFINE INPUT TABLE items(payload ROW(id INT))",
                "DEFINE INPUT TABLE items LIKE row_source")) {
            var compiler = new FunctionCompiler(schema, new CompileManager());
            var error = assertThrows(IllegalArgumentException.class, () -> compiler.compileAllSql(List.of(
                    "CREATE SQL FUNCTION row_input", input, "RETURN items")));
            assertEquals("ROW column types are not supported", error.getMessage());
        }
    }

    @Test
    void earlyIfReturnStopsLaterStatementsInSerialAndParallelModes() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            String name = parallel ? "early_parallel" : "early_serial";
            SqlFunctionBindable function = compile(
                    name,
                    "SET 'return_stage' = 'before'",
                    "CACHE TABLE early_result AS SELECT 1 AS id",
                    "IF (SELECT TRUE) THEN (RETURN SELECT id FROM early_result)",
                    "SET 'return_stage' = 'after'",
                    "CACHE TABLE should_not_exist AS SELECT 99 AS id",
                    "RETURN SELECT 2 AS id"
            );

            var context = new ExecuteContextImpl(schema);
            assertEquals(1, function.bind(context).toList().get(0)[0]);
            assertEquals("before", context.getVariable("return_stage"));
            assertNull(schema.getTable("should_not_exist", false));
        }
    }

    @Test
    void parallelStagesPreserveCacheSnapshotsAroundSetAndAssert() throws Exception {
        SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(true);
        var function = compile(
                "sequential_stage_values",
                "SET 'stage_value' = 'before'",
                "CACHE TABLE source_table AS SELECT 1 AS id",
                "ASSERT SELECT id = 1 FROM source_table",
                "CACHE TABLE before_update AS SELECT * FROM source_table",
                "SET 'stage_value' = 'after'",
                "CACHE TABLE source_table AS SELECT 2 AS id",
                "RETURN SELECT before_update.id AS before_id, source_table.id AS after_id "
                        + "FROM before_update CROSS JOIN source_table"
        );
        var context = new ExecuteContextImpl(schema);

        assertArrayEquals(new Object[]{1, 2}, function.bind(context).single());
        assertEquals("after", context.getVariable("stage_value"));
    }

    @Test
    void failedAssertPreventsVariableAndTableWritesInLaterStages() throws Exception {
        SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(true);
        var function = compile(
                "failed_stage_barrier",
                "SET 'stage_value' = 'before'",
                "CACHE TABLE checked_stage AS SELECT 0 AS id",
                "ASSERT SELECT id = 1 FROM checked_stage",
                "CACHE TABLE skipped_stage AS SELECT 1 AS id",
                "SET 'stage_value' = 'after'",
                "RETURN skipped_stage"
        );
        var context = new ExecuteContextImpl(schema);

        var failure = assertThrows(RuntimeException.class, () -> function.bind(context));
        assertTrue(ExceptionUtils.getRootCauseMessage(failure).contains("assert failed"));
        assertEquals("before", context.getVariable("stage_value"));
        assertNull(schema.getTable("skipped_stage", false));
    }

    @Test
    void falseIfWithoutElseContinuesToTopLevelReturn() throws Exception {
        SqlFunctionBindable function = compile(
                "return_fallthrough",
                "IF (SELECT FALSE) THEN (RETURN SELECT 1 AS id)",
                "RETURN SELECT 2 AS id"
        );

        assertEquals(2, function.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
    }

    @Test
    void ifWithTwoReturnBranchesExecutesSelectedBranch() throws Exception {
        for (boolean parallel : List.of(false, true)) {
            SqlRecConfigs.PARALLELISM_EXEC.setDefaultValue(parallel);
            String suffix = parallel ? "parallel" : "serial";
            SqlFunctionBindable trueFunction = compile(
                    "return_if_true_" + suffix,
                    "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)",
                    "RETURN"
            );
            SqlFunctionBindable falseFunction = compile(
                    "return_if_false_" + suffix,
                    "IF (SELECT FALSE) THEN (RETURN SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)",
                    "RETURN"
            );

            assertEquals(1, trueFunction.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
            assertEquals(2, falseFunction.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
            assertEquals("id", trueFunction.getReturnDataFields().get(0).getName().toLowerCase());
        }
    }

    @Test
    void compiledTimeinReturnCommitsTheSelectedBranch() throws Exception {
        for (long timeout : new long[]{1000, 0, -1}) {
            SqlFunctionBindable function = compile(
                    timeout < 0 ? "return_timein_negative" : "return_timein_" + timeout,
                    "IF TIMEIN (SELECT " + timeout + ") THEN (RETURN SELECT 1 AS id) "
                            + "ELSE (RETURN SELECT 2 AS id)",
                    "RETURN"
            );

            assertEquals(timeout > 0 ? 1 : 2, function.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
        }
    }

    @Test
    void returnCallTracksTransitiveSqlFunctionDependencies() throws Exception {
        compile("dependency_leaf", "RETURN SELECT 1 AS id");
        var middle = compile("dependency_middle", "RETURN CALL dependency_leaf()");
        SqlFunctionBindable root = compile("dependency_root", "RETURN CALL dependency_middle()");

        assertEquals(List.of(middle), root.directCallees());
        assertEquals("dependency_middle->dependency_leaf", root.dependencyPaths().get("dependency_leaf"));
    }

    @Test
    void ifReturnKeepsEachDependencyPathWithItsBranch() throws Exception {
        compile("leaf_left", "RETURN SELECT 1 AS id");
        compile("leaf_right", "RETURN SELECT 2 AS id");
        compile("leaf_shared", "RETURN SELECT 3 AS id");
        var left = compile("dependency_left", "CALL leaf_shared()", "RETURN CALL leaf_left()");
        var right = compile("dependency_right", "CALL leaf_shared()", "RETURN CALL leaf_right()");
        SqlFunctionBindable root = compile(
                "dependency_if_root",
                "IF (SELECT TRUE) THEN (RETURN CALL dependency_left()) "
                        + "ELSE (RETURN CALL dependency_right())",
                "RETURN"
        );

        assertEquals(List.of(left, right), root.directCallees());
        assertEquals(Map.of(
                "dependency_left", "dependency_left",
                "dependency_right", "dependency_right",
                "leaf_left", "dependency_left->leaf_left",
                "leaf_right", "dependency_right->leaf_right",
                "leaf_shared", "dependency_left->leaf_shared"), root.dependencyPaths());

        var direct = compile("dependency_direct", "CALL dependency_if_root()", "RETURN CALL leaf_shared()");
        assertEquals("leaf_shared", direct.dependencyPaths().get("leaf_shared"));
    }

    @Test
    void reportsCircularDependencyThroughTheElseBranch() throws Exception {
        compile("cycle_root", "RETURN SELECT 2 AS id");
        compile("other_branch", "RETURN SELECT 1 AS id");
        compile("cycle_branch", "RETURN CALL cycle_root()");

        Exception failure = assertCompileError("cycle_root",
                "IF (SELECT TRUE) THEN (RETURN CALL other_branch()) ELSE (RETURN CALL cycle_branch())",
                "RETURN");

        assertTrue(failure.getMessage().contains("circular dependency: cycle_branch->cycle_root"),
                failure::getMessage);
    }

    @Test
    void topLevelReturnRemainsRequiredAsFunctionTerminator() {
        RuntimeException error = assertThrows(RuntimeException.class, () ->
                new CompileManager().compileSqlFunction("missing_terminator", List.of(
                        "CREATE SQL FUNCTION missing_terminator",
                        "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id)"
                ))
        );

        assertTrue(error.getMessage().contains("function define end without return"));
    }

    @Test
    void exhaustiveIfRejectsDataReturningTerminator() {
        Exception error = assertCompileError(
                "exhaustive_if_data_terminator",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)",
                "RETURN SELECT 3 AS id"
        );

        assertTrue(error.getMessage().contains("exactly one empty RETURN"));
    }

    @Test
    void exhaustiveIfRejectsStatementsBeforeTerminator() {
        Exception error = assertCompileError(
                "exhaustive_if_extra_statement",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)",
                "SELECT 3 AS id",
                "RETURN"
        );

        assertTrue(error.getMessage().contains("exactly one empty RETURN"));
    }

    @Test
    void statementsAfterTopLevelReturnAreRejected() {
        Exception error = assertThrows(Exception.class, () -> new FunctionCompiler(schema, new CompileManager())
                .compileAllSql(List.of(
                        "CREATE SQL FUNCTION after_return",
                        "RETURN",
                        "SELECT 1"
                )));

        assertTrue(error.getMessage().contains("sql after return is invalid"));
    }

    @Test
    void returningUnknownTableIsRejected() {
        Exception error = assertCompileError(
                "unknown_return_table",
                "RETURN missing_table"
        );

        assertTrue(error.getMessage().contains("return table not found"));
    }

    @Test
    void returningANonCacheTableIsRejected() {
        CalciteSchema compileSchema = CalciteSchema.createRootSchema(false);
        compileSchema.add("regular_table", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory typeFactory) {
                return typeFactory.builder().add("id", SqlTypeName.INTEGER).build();
            }
        });
        FunctionCompiler compiler = new FunctionCompiler(compileSchema, new CompileManager());

        Exception error = assertThrows(Exception.class, () -> compiler.compileAllSql(List.of(
                "CREATE SQL FUNCTION non_cache_return",
                "RETURN regular_table"
        )));

        assertTrue(error.getMessage().contains("return table is not cache table"));
    }

    @Test
    void cacheAndReturnRejectAsyncSources() {
        for (String sql : List.of("RETURN CALL anything() ASYNC", "CACHE TABLE output AS CALL anything() ASYNC")) {
            Exception error = assertCompileError("async_source", sql, "RETURN");
            assertEquals("CACHE and RETURN require a synchronous CALL", error.getMessage());
        }
    }

    @Test
    void ifRejectsElseOnlyReturn() {
        Exception error = assertCompileError(
                "else_only_return",
                "IF (SELECT FALSE) THEN (SELECT 1 AS id) ELSE (RETURN SELECT 2 AS id)",
                "RETURN SELECT 2 AS id"
        );

        assertTrue(error.getMessage().contains("IF with RETURN"));
    }

    @Test
    void ifRejectsReturningThenAndNonReturningElse() {
        Exception error = assertCompileError(
                "mixed_return_else",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) ELSE (SELECT 2 AS id)",
                "RETURN SELECT 1 AS id"
        );

        assertTrue(error.getMessage().contains("IF with RETURN"));
    }

    @Test
    void ifRejectsIncompatibleReturnBranchSchemas() {
        Exception error = assertCompileError(
                "branch_schema_mismatch",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id) "
                        + "ELSE (RETURN SELECT CAST(2 AS BIGINT) AS id)",
                "RETURN SELECT 1 AS id"
        );

        assertTrue(error.getMessage().contains("field type not equal"));
    }

    @Test
    void functionRejectsEmptyAndDataReturnsAcrossNodes() {
        Exception error = assertCompileError(
                "empty_data_mismatch",
                "IF (SELECT TRUE) THEN (RETURN)",
                "RETURN SELECT 1 AS id"
        );

        assertTrue(error.getMessage().contains("all return data or all return empty"));
    }

    @Test
    void functionRejectsDifferentReturnSchemasAcrossNodes() {
        Exception error = assertCompileError(
                "node_schema_mismatch",
                "IF (SELECT TRUE) THEN (RETURN SELECT 1 AS id)",
                "RETURN SELECT CAST(1 AS BIGINT) AS id"
        );

        assertTrue(error.getMessage().contains("field type not equal"));
    }

    @Test
    void matchingReturnSchemasAcrossNodesCompileSuccessfully() throws Exception {
        SqlFunctionBindable function = compile(
                "matching_return_schemas",
                "IF (SELECT FALSE) THEN (RETURN SELECT 1 AS id)",
                "RETURN SELECT 2 AS id"
        );

        assertFalse(function.getReturnDataFields().isEmpty());
        assertEquals(2, function.bind(new ExecuteContextImpl(schema)).toList().get(0)[0]);
    }

    private SqlFunctionBindable compile(String name, String... body) throws Exception {
        List<String> sql = new ArrayList<>();
        sql.add("CREATE SQL FUNCTION " + name);
        sql.addAll(Arrays.asList(body));
        return new CompileManager().compileSqlFunction(name, sql);
    }

    private Exception assertCompileError(String name, String... body) {
        return assertThrows(Exception.class, () -> compile(name, body));
    }
}
