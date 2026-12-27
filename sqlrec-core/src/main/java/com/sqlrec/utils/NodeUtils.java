package com.sqlrec.utils;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.utils.FilterUtils;
import org.apache.calcite.adapter.enumerable.EnumerableLimit;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.Schemas;
import org.apache.calcite.sql.*;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.BuiltInMethod;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class NodeUtils {
    public static boolean isScanKVTable(RelNode relNode) {
        return getScanKVTable(relNode) != null;
    }

    public static SqlRecKvTable getScanKVTable(RelNode relNode) {
        RelOptTable table = getScanTable(relNode);
        if (table == null) {
            return null;
        }
        return table.unwrap(SqlRecKvTable.class);
    }

    public static CacheTable getScanCacheTable(RelNode relNode) {
        RelOptTable table = getScanTable(relNode);
        if (table == null) {
            return null;
        }
        return table.unwrap(CacheTable.class);
    }

    public static RelOptTable getScanTable(RelNode aNode) {
        if (aNode instanceof RelSubset relNode) {
            List<RelNode> inputs = relNode.getRelList();
            for (RelNode input : inputs) {
                if (input instanceof TableScan tableScan) {
                    return tableScan.getTable();
                }
            }
        }

        if (aNode instanceof TableScan tableScan) {
            return tableScan.getTable();
        }

        return null;
    }

    /** Generates a table lookup in the resolved schema for an enumerable plan. */
    public static Expression tableExpression(RelOptTable table, Class<?> tableType) {
        List<String> qualifiedName = table.getQualifiedName();
        if (!(table.getRelOptSchema() instanceof CalciteCatalogReader catalogReader)) {
            throw new IllegalArgumentException("Table " + qualifiedName + " requires a CalciteCatalogReader");
        }
        CalciteSchema.TableEntry tableEntry = SqlValidatorUtil.getTableEntry(catalogReader, qualifiedName);
        if (tableEntry == null) {
            throw new IllegalArgumentException("Table not found: " + qualifiedName);
        }
        Expression lookup = Expressions.call(
                Schemas.expression(tableEntry.schema.plus()),
                BuiltInMethod.SCHEMA_GET_TABLE.method,
                Expressions.constant(tableEntry.name));
        return Expressions.convert_(lookup, tableType);
    }

    /** Returns the column index in each input for a single cross-input equality. */
    public static Map.@Nullable Entry<Integer, Integer> getJoinKeyColIndex(RexNode condition, int leftFieldCount) {
        if (!(condition instanceof RexCall call) || call.getKind() != SqlKind.EQUALS
                || call.getOperands().size() != 2
                || !(FilterUtils.stripWideningVarcharCasts(call.getOperands().get(0)) instanceof RexInputRef first)
                || !(FilterUtils.stripWideningVarcharCasts(call.getOperands().get(1)) instanceof RexInputRef second)) {
            return null;
        }

        int leftKey = Math.min(first.getIndex(), second.getIndex());
        int rightKey = Math.max(first.getIndex(), second.getIndex()) - leftFieldCount;
        return leftKey < leftFieldCount && rightKey >= 0 ? Map.entry(leftKey, rightKey) : null;
    }

    public static boolean isTrueCondition(LogicalJoin join) {
        RexNode condition = join.getCondition();
        if (condition instanceof RexLiteral literal) {
            if (literal.getValue() instanceof Boolean value) {
                return value;
            }
            if (literal.getValue() instanceof BigDecimal value) {
                return value.compareTo(BigDecimal.ONE) == 0;
            }
        }
        if (condition instanceof RexCall call) {
            if (call.getOperator().getKind() == SqlKind.EQUALS) {
                RexNode left = call.getOperands().get(0);
                RexNode right = call.getOperands().get(1);
                if (left instanceof RexLiteral && right instanceof RexLiteral) {
                    return left.equals(right);
                }
            }
        }
        return false;
    }

    public static boolean containsCte(@Nullable SqlNode node) {
        if (node == null) {
            return false;
        }
        if (node instanceof SqlWith || node.getKind() == SqlKind.WITH) {
            return true;
        }

        List<SqlNode> children = switch (node) {
            case SqlNodeList list -> list.getList();
            case SqlCall call -> call.getOperandList();
            default -> List.of();
        };
        for (SqlNode child : children) {
            if (containsCte(child)) {
                return true;
            }
        }
        return false;
    }

    /** Returns table arguments of a CALL, preserving the spelling of each identifier. */
    public static Set<String> inputTableNames(List<SqlNode> inputs) {
        Set<String> names = new HashSet<>();
        for (SqlNode input : inputs) {
            if (input instanceof SqlIdentifier identifier) {
                names.add(identifier.getSimple());
            }
        }
        return names;
    }

    public static List<String> getTableFromSqlNode(SqlNode flinkSqlNode) {
        List<String> tableNames = new ArrayList<>();
        if (flinkSqlNode == null) {
            return tableNames;
        }

        flinkSqlNode.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                // SELECT owns its FROM tree. Collecting JOIN/AS here again would duplicate its tables.
                collectTableNames(tableReference(call), tableNames);
                return super.visit(call);
            }
        });
        return tableNames;
    }

    private static SqlNode tableReference(SqlNode node) {
        return switch (node) {
            case SqlSelect select -> select.getFrom();
            case SqlInsert insert -> insert.getTargetTable();
            case SqlUpdate update -> update.getTargetTable();
            case SqlDelete delete -> delete.getTargetTable();
            case null, default -> null;
        };
    }

    private static void collectTableNames(SqlNode sqlNode, List<String> tableNames) {
        if (sqlNode instanceof SqlIdentifier identifier) {
            tableNames.add(normalizeTableName(identifier.names));
        } else if (sqlNode instanceof SqlJoin join) {
            collectTableNames(join.getLeft(), tableNames);
            collectTableNames(join.getRight(), tableNames);
        } else if (sqlNode instanceof SqlSelect) {
            // The visitor handles nested SELECT statements independently.
            return;
        } else if (sqlNode instanceof SqlCall call) {
            if (call.getKind() == SqlKind.AS && !call.getOperandList().isEmpty()) {
                // A table alias wraps the actual table/query in operand 0. Do not visit
                // the alias identifier itself, since it is not a table dependency.
                collectTableNames(call.getOperandList().get(0), tableNames);
            }
        }
    }

    /** Checks for a root UNION through single-input nodes such as sorts and projections. */
    public static boolean hasUnionRoot(@Nullable RelNode current) {
        while (current != null) {
            if (current instanceof Union) {
                return true;
            }
            List<RelNode> inputs = current.getInputs();
            if (inputs.size() != 1) {
                return false;
            }
            current = inputs.getFirst();
        }
        return false;
    }

    /** A JOIN or aggregate in any branch disables recovery for the whole UNION. */
    public static boolean isSimpleUnion(RelNode plan) {
        return hasUnionRoot(plan) && isSimpleUnionInput(plan);
    }

    private static boolean isSimpleUnionInput(RelNode node) {
        if (node instanceof TableScan || node instanceof Values) {
            return true;
        }
        if (node instanceof Union || node instanceof Project || node instanceof Filter
                || node instanceof Calc || node instanceof Sort || node instanceof EnumerableLimit) {
            return node.getInputs().stream().allMatch(NodeUtils::isSimpleUnionInput);
        }
        return false;
    }

    public record TableAccess(Set<String> reads, Set<String> writes) {}

    /** Use resolved tables so SQL aliases never become dependencies. */
    public static TableAccess tableAccess(RelNode plan) {
        if (plan == null) {
            return new TableAccess(Set.of(), Set.of());
        }
        Set<String> reads = new HashSet<>();
        Set<String> writes = new HashSet<>();
        new RelVisitor() {
            @Override
            public void visit(RelNode node, int ordinal, RelNode parent) {
                if (node instanceof TableScan scan) {
                    reads.add(normalizeTableName(scan.getTable().getQualifiedName()));
                } else if (node instanceof TableModify modify) {
                    writes.add(normalizeTableName(modify.getTable().getQualifiedName()));
                }
                super.visit(node, ordinal, parent);
            }
        }.go(plan);
        return new TableAccess(Set.copyOf(reads), Set.copyOf(writes));
    }

    public static String normalizeTableName(String tableName) {
        return tableName == null ? null : tableName.toLowerCase(Locale.ROOT);
    }

    public static Set<String> normalizeTableNames(Set<String> tableNames) {
        Set<String> normalized = new HashSet<>();
        for (String name : tableNames) {
            normalized.add(normalizeTableName(name));
        }
        return normalized;
    }

    private static String normalizeTableName(List<String> qualifiedName) {
        return normalizeTableName(String.join(".", qualifiedName));
    }
}
