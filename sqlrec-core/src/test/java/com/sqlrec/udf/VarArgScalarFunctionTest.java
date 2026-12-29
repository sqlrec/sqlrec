package com.sqlrec.udf;

import com.sqlrec.compiler.CompileManager;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VarArgScalarFunctionTest {
    private final CalciteSchema root = CalciteSchema.createRootSchema(false);

    @BeforeEach
    void register() throws Exception {
        var schema = root.add("default", new AbstractSchema());
        UdfManager.addFunction(schema, "join_words", JoinWords.class.getName());
        UdfManager.addFunction(schema, "first_words", FirstWords.class.getName());
        UdfManager.addFunction(schema, "describe_args", DescribeArgs.class.getName());
        UdfManager.addFunction(schema, "sum_ints", SumInts.class.getName());
    }

    private BindableInterface compile(String sql) throws Exception {
        return new CompileManager().compileSql(SqlRecSqlParser.parse(sql), root, "default", sql);
    }

    private Object[] query(String sql) throws Exception {
        return compile(sql).bind(new ExecuteContextImpl(root)).single();
    }

    @Test
    void packsEmptySingleAndMultipleArguments() throws Exception {
        assertArrayEquals(new Object[]{"", "a", "a-b-c", "a-null-c"},
                query("SELECT join_words(), join_words('a'), join_words('a','b','c'), "
                        + "join_words('a', NULL, 'c')"));
    }

    @Test
    void acceptsUnicodeLiteralsInVarArgs() throws Exception {
        assertArrayEquals(new Object[]{"无线-耳机"}, query("SELECT join_words('无线','耳机')"));
    }

    @Test
    void preservesFixedPrefixAndInjectsContextWithoutConsumingAnArgument() throws Exception {
        assertArrayEquals(new Object[]{"", "a", "a,b"},
                query("SELECT first_words(0), first_words(1,'a'), first_words(2,'a','b','c')"));
    }

    @Test
    void boxesHeterogeneousValuesAndPreservesNulls() throws Exception {
        assertArrayEquals(new Object[]{"Integer:7|String:abc|Boolean:true|null"},
                query("SELECT describe_args(7, 'abc', TRUE, CAST(NULL AS VARCHAR))"));
    }

    @Test
    void packsPrimitiveArraysAndEvaluatesEachRow() throws Exception {
        var rows = compile("SELECT sum_ints(), sum_ints(x, x + 1, 10) FROM (VALUES (2), (5)) AS t(x) ORDER BY x")
                .bind(new ExecuteContextImpl(root)).toList();
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{0, 15}, rows.get(0));
        assertArrayEquals(new Object[]{0, 21}, rows.get(1));
    }

    @Test
    void rejectsMissingPrefixAndWrongTypesBeforeExecution() {
        for (String args : new String[]{"", "'bad','word'", "1,'valid',TRUE"}) {
            assertThrows(CalciteContextException.class, () -> compile("SELECT first_words(" + args + ")"), args);
        }
    }

    public static class JoinWords {
        public static String evaluate(String... words) {
            return String.join("-", words);
        }
    }

    public static class FirstWords {
        public String evaluate(DataContext context, Integer limit, String... words) {
            if (context == null) throw new IllegalArgumentException("Missing context");
            return Arrays.stream(words).limit(limit).collect(Collectors.joining(","));
        }
    }

    public static class DescribeArgs {
        public static String evaluate(Object... args) {
            return Arrays.stream(args).map(a -> a == null ? "null" : a.getClass().getSimpleName() + ":" + a)
                    .collect(Collectors.joining("|"));
        }
    }

    public static class SumInts {
        public static int evaluate(int... values) {
            return Arrays.stream(values).sum();
        }
    }
}
