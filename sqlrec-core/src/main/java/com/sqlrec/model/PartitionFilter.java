package com.sqlrec.model;

import org.antlr.runtime.Token;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.HiveSqlDialect;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.hadoop.hive.metastore.PartFilterExprUtil;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;

final class PartitionFilter {
    private static final HiveSqlDialect FILTER_DIALECT = new HiveSqlDialect(HiveSqlDialect.DEFAULT_CONTEXT) {
        @Override
        public void quoteStringLiteral(StringBuilder out, String charsetName, String value) {
            // The metastore filter parser strips the enclosing quotes and preserves the contents.
            char quote = value.indexOf('\'') < 0 ? '\'' : '"';
            if (value.indexOf(quote) >= 0) {
                throw new IllegalArgumentException("Hive partition filter string literals cannot contain both quote characters");
            }
            out.append(quote).append(value).append(quote);
        }
    };

    private PartitionFilter() {}

    static String format(SqlNode condition, Table table, String tableName) {
        if (table.getPartitionKeysSize() == 0) {
            throw new IllegalArgumentException("WHERE requires a partitioned Hive data source: " + tableName);
        }
        condition.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlIdentifier identifier) {
                if (!identifier.isSimple() || table.getPartitionKeys().stream()
                        .noneMatch(key -> key.getName().equalsIgnoreCase(identifier.getSimple()))) {
                    throw new IllegalArgumentException("WHERE can only use unqualified Hive partition columns: "
                            + identifier + " in " + tableName);
                }
                return null;
            }
        });
        String filter = condition.toSqlString(config -> config.withDialect(FILTER_DIALECT)
                .withQuoteAllIdentifiers(false)).getSql();
        try {
            // Hive's filter rule does not require EOF, so explicitly reject an unparsed suffix.
            if (PartFilterExprUtil.getFilterParser(filter).getTokenStream().LA(1) == Token.EOF) {
                return filter;
            }
        } catch (MetaException | NumberFormatException e) {
            throw new IllegalArgumentException("WHERE must be a Hive partition filter for " + tableName + ": " + condition, e);
        }
        throw new IllegalArgumentException("WHERE must be a Hive partition filter for " + tableName + ": " + condition);
    }
}
