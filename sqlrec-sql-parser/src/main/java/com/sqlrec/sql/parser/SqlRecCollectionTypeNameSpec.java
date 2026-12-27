package com.sqlrec.sql.parser;

import org.apache.calcite.sql.SqlTypeNameSpec;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.sql.parser.type.ExtendedSqlCollectionTypeNameSpec;

/** SQLRec's {@code ARRAY<T>} / {@code MULTISET<T>} type spelling. */
public final class SqlRecCollectionTypeNameSpec extends ExtendedSqlCollectionTypeNameSpec {
    public SqlRecCollectionTypeNameSpec(
            SqlTypeNameSpec elementType,
            SqlTypeName collectionType,
            boolean elementNullable,
            SqlParserPos pos) {
        super(elementType, elementNullable, collectionType, false, pos);
    }

    public boolean isElementNullable() {
        return elementNullable();
    }

    @Override
    public void unparse(SqlWriter writer, int leftPrec, int rightPrec) {
        writer.keyword(getCollectionTypeName().getName());
        writer.setNeedWhitespace(false);
        writer.print("<");
        writer.setNeedWhitespace(true);
        getElementTypeName().unparse(writer, leftPrec, rightPrec);
        if (!elementNullable()) {
            writer.keyword("NOT NULL");
        }
        writer.print(">");
    }
}
