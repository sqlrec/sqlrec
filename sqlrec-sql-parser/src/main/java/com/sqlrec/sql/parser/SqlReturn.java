package com.sqlrec.sql.parser;

import org.apache.calcite.sql.*;
import org.apache.calcite.sql.parser.SqlParserPos;

import java.util.List;

public class SqlReturn extends SqlCall implements SqlRecStatement {
    public static final SqlSpecialOperator OPERATOR = new SqlSpecialOperator("RETURN", SqlKind.OTHER);

    private final SqlNode source;

    public SqlReturn(SqlParserPos pos, SqlNode source) {
        super(pos);
        this.source = source;
    }

    @Override
    public SqlOperator getOperator() {
        return OPERATOR;
    }

    @Override
    public List<SqlNode> getOperandList() {
        return source == null ? List.of() : List.of(source);
    }

    @Override
    public void unparse(SqlWriter writer, int leftPrec, int rightPrec) {
        writer.keyword("RETURN");
        if (source != null) {
            source.unparse(writer, leftPrec, rightPrec);
        }
    }

    public SqlNode getSource() {
        return source;
    }
}
