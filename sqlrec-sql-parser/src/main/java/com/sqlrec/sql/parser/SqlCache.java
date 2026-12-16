package com.sqlrec.sql.parser;

import org.apache.calcite.sql.*;
import org.apache.calcite.sql.parser.SqlParserPos;

import java.util.List;
import java.util.Objects;

public class SqlCache extends SqlCall implements SqlRecStatement {
    public static final SqlSpecialOperator OPERATOR = new SqlSpecialOperator("CACHE", SqlKind.OTHER);

    private final SqlIdentifier tableName;
    private final SqlNode source;

    public SqlCache(SqlParserPos pos, SqlIdentifier tableName, SqlNode source) {
        super(pos);
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        this.source = Objects.requireNonNull(source, "source");
    }

    @Override
    public SqlOperator getOperator() {
        return OPERATOR;
    }

    @Override
    public List<SqlNode> getOperandList() {
        return List.of(tableName, source);
    }

    @Override
    public void unparse(SqlWriter writer, int leftPrec, int rightPrec) {
        writer.keyword("CACHE");
        writer.keyword("TABLE");
        tableName.unparse(writer, leftPrec, rightPrec);
        writer.keyword("AS");
        source.unparse(writer, leftPrec, rightPrec);
    }

    public SqlIdentifier getTableName() {
        return tableName;
    }

    public SqlNode getSource() {
        return source;
    }
}
