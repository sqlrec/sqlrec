package com.sqlrec.compiler;

import com.sqlrec.sql.parser.SqlCallSqlFunction;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.sql.parser.SqlReturn;
import com.sqlrec.sql.parser.SqlUnparseUtils;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlReturnParserTest {

    @Test
    void parsesEmptyReturn() throws Exception {
        SqlReturn sqlReturn = parse("RETURN");

        assertNull(sqlReturn.getSource());
        assertTrue(sqlReturn.getOperandList().isEmpty());
        assertEquals("RETURN", plainSql(sqlReturn));
    }

    @Test
    void parsesTableReturn() throws Exception {
        SqlReturn sqlReturn = parse("RETURN result_table");

        var table = assertInstanceOf(SqlIdentifier.class, sqlReturn.getSource());
        assertEquals("result_table", table.getSimple());
        assertEquals(1, sqlReturn.getOperandList().size());
        assertEquals("RETURNRESULT_TABLE", plainSql(sqlReturn));
    }

    @Test
    void parsesSelectReturn() throws Exception {
        SqlReturn sqlReturn = parse("RETURN SELECT id FROM source_table WHERE id > 1");

        assertInstanceOf(SqlSelect.class, sqlReturn.getSource());
        assertEquals(1, sqlReturn.getOperandList().size());
        assertEquals(
                "RETURNSELECTIDFROMSOURCE_TABLEWHEREID>1",
                plainSql(sqlReturn)
        );
    }

    @Test
    void parsesCallReturnIncludingCallOptions() throws Exception {
        SqlReturn sqlReturn = parse(
                "RETURN CALL child(input_table) LIKE FUNCTION 'shape' PARTITION BY input_table SIZE 10"
        );

        var call = assertInstanceOf(SqlCallSqlFunction.class, sqlReturn.getSource());
        assertFalse(call.isAsync());
        assertEquals(1, sqlReturn.getOperandList().size());
        assertTrue(plainSql(sqlReturn).startsWith("RETURNCALLCHILD(INPUT_TABLE)"));
    }

    @Test
    void parsesAsyncCallSoCompilerCanRejectItExplicitly() throws Exception {
        SqlReturn sqlReturn = parse("RETURN CALL child(input_table) ASYNC");

        assertTrue(assertInstanceOf(SqlCallSqlFunction.class, sqlReturn.getSource()).isAsync());
    }

    private static SqlReturn parse(String sql) throws Exception {
        SqlNode node = SqlRecSqlParser.parse(sql);
        SqlReturn statement = assertInstanceOf(SqlReturn.class, node);
        String formatted = SqlUnparseUtils.format(statement);
        assertEquals(formatted, SqlUnparseUtils.format(SqlRecSqlParser.parse(formatted)));
        return statement;
    }

    private static String plainSql(SqlNode node) {
        return SqlParseTest.getPlainSql(SqlUnparseUtils.format(node));
    }
}
