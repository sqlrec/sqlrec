package com.sqlrec.compiler;

import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.sql.parser.SqlUnparseUtils;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.flink.sql.parser.ddl.SqlSet;
import org.apache.flink.sql.parser.ddl.SqlUseDatabase;
import org.apache.flink.sql.parser.dql.SqlShowTables;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SqlCommandCompatibilityTest {
    @Test
    void setValuesSurviveParsingAndCanonicalRendering() throws Exception {
        for (String sql : List.of(
                "SET table.sql-dialect=default;",
                "-- before\nSET\tparallelism.default=2 -- after",
                "SET key='it''s a;b=c'",
                "SET normalizer=method=minmax,min=0,max=100",
                "SET key=;")) {
            SqlSet original = assertInstanceOf(SqlSet.class, SqlRecSqlParser.parse(sql));
            SqlSet reparsed = assertInstanceOf(SqlSet.class,
                    SqlRecSqlParser.parse(SqlUnparseUtils.format(original)));
            assertEquals(original.getKeyString(), reparsed.getKeyString(), sql);
            assertEquals(original.getValueString(), reparsed.getValueString(), sql);
        }
    }

    @Test
    void defaultDatabaseCompatibilitySurvivesCanonicalRendering() throws Exception {
        for (String sql : List.of("USE DEFAULT;", "SHOW TABLES IN default;", "SHOW TABLES FROM DEFAULT")) {
            SqlNode original = SqlRecSqlParser.parse(sql);
            SqlNode reparsed = SqlRecSqlParser.parse(SqlUnparseUtils.format(original));
            assertEquals(original.getClass(), reparsed.getClass());
            if (reparsed instanceof SqlUseDatabase use) {
                assertArrayEquals(new String[]{"default"}, use.fullDatabaseName());
            } else {
                assertArrayEquals(new String[]{"default"}, ((SqlShowTables) reparsed).fullDatabaseName());
            }
        }
    }

    @Test
    void malformedCommandsAreRejectedAtTheirOriginalPositions() {
        SqlParseException error = assertThrows(SqlParseException.class,
                () -> SqlRecSqlParser.parse("-- before\nSET key='value' extra"));
        assertEquals(2, error.getPos().getLineNum());
        assertEquals(17, error.getPos().getColumnNum());
        assertThrows(SqlParseException.class, () -> SqlRecSqlParser.parse("usedefault"));
        assertThrows(SqlParseException.class, () -> SqlRecSqlParser.parse("SET key=value; DROP TABLE t"));
    }
}
