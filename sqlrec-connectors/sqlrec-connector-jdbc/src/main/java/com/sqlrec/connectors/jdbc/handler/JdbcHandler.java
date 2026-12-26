package com.sqlrec.connectors.jdbc.handler;

import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.CalciteValueUtils;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.connectors.jdbc.config.JdbcConfig;
import com.sqlrec.connectors.jdbc.sql.JdbcSqlBuilder;
import com.sqlrec.connectors.jdbc.sql.JdbcStatement;
import com.sqlrec.connectors.jdbc.utils.JdbcDataSourceUtils;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JdbcHandler {
    private final JdbcConfig jdbcConfig;
    private final List<SqlTypeName> columnTypes;
    private final String arrayColumn;

    public JdbcHandler(JdbcConfig jdbcConfig) {
        this.jdbcConfig = jdbcConfig;
        this.columnTypes = jdbcConfig.fieldSchemas.stream()
                .map(field -> DataTypeUtils.getRelDataType(field.getType()).getSqlTypeName())
                .collect(Collectors.toList());
        String firstArrayColumn = null;
        for (int i = 0; i < columnTypes.size(); i++) {
            if (columnTypes.get(i) == SqlTypeName.ARRAY) {
                firstArrayColumn = jdbcConfig.fieldSchemas.get(i).getName();
                break;
            }
        }
        this.arrayColumn = firstArrayColumn;
    }

    public List<Object[]> scan(List<RexNode> filters) {
        JdbcStatement statement = JdbcSqlBuilder.select(
                jdbcConfig.url, jdbcConfig.tableName, jdbcConfig.fieldSchemas, filters);
        return query(statement, "Failed to scan table " + jdbcConfig.tableName);
    }

    public Map<Object, List<Object[]>> getByPrimaryKey(Set<Object> keySet) {
        if (keySet == null || keySet.isEmpty()) {
            return Collections.emptyMap();
        }

        JdbcStatement statement = JdbcSqlBuilder.selectByPrimaryKey(
                        jdbcConfig.url, jdbcConfig.tableName, jdbcConfig.fieldSchemas,
                        jdbcConfig.primaryKey, keySet.size())
                .withParameters(keySet.stream().map(this::storageKey).collect(Collectors.toList()));
        List<Object[]> rows = query(statement,
                "Failed to query by primary key from table " + jdbcConfig.tableName);
        return RowTransformUtils.groupRowsByKey(rows, jdbcConfig.primaryKeyIndex);
    }

    public boolean upsert(Object[] data) {
        JdbcStatement statement = upsertTemplate().withParameters(storageValues(data));
        update(statement, "Failed to upsert into table " + jdbcConfig.tableName);
        return true;
    }

    public boolean delete(Object[] data) {
        JdbcStatement statement = deleteTemplate()
                .withParameters(Collections.singletonList(storageKey(data[jdbcConfig.primaryKeyIndex])));
        update(statement, "Failed to delete from table " + jdbcConfig.tableName);
        return true;
    }

    /**
     * Batched upsert: one prepared statement + addBatch/executeBatch instead of one
     * round trip per row. On MySQL, pairing this with
     * {@code rewriteBatchedStatements=true} (via {@code jdbcProperties}) rewrites the
     * batch into multi-values inserts for another order-of-magnitude gain.
     */
    public boolean upsertBatch(Collection<? extends Object[]> dataList) {
        if (dataList == null || dataList.isEmpty()) {
            return true;
        }
        executeBatch(
                dataList,
                upsertTemplate(),
                this::storageValues,
                "Failed to batch upsert into table " + jdbcConfig.tableName
        );
        return true;
    }

    public boolean deleteBatch(Collection<? extends Object[]> dataList) {
        if (dataList == null || dataList.isEmpty()) {
            return true;
        }
        executeBatch(
                dataList,
                deleteTemplate(),
                (Object[] data) -> Collections.singletonList(storageKey(data[jdbcConfig.primaryKeyIndex])),
                "Failed to batch delete from table " + jdbcConfig.tableName
        );
        return true;
    }

    public int updateBatch(List<Object[]> oldRows, List<Object[]> newRows, List<Integer> updateIndexes) {
        if (oldRows.isEmpty()) {
            return 0;
        }
        List<FieldSchema> updateFields = updateIndexes.stream()
                .map(jdbcConfig.fieldSchemas::get).collect(Collectors.toList());
        JdbcStatement template = JdbcSqlBuilder.updateByPrimaryKey(
                jdbcConfig.url, jdbcConfig.tableName, updateFields, jdbcConfig.primaryKey);
        List<List<Object>> parameters = new ArrayList<>(oldRows.size());
        for (int i = 0; i < oldRows.size(); i++) {
            Object[] newRow = newRows.get(i);
            List<Object> values = new ArrayList<>(updateIndexes.size() + 1);
            for (int index : updateIndexes) {
                values.add(CalciteValueUtils.toJava(newRow[index], columnTypes.get(index)));
            }
            values.add(storageKey(oldRows.get(i)[jdbcConfig.primaryKeyIndex]));
            parameters.add(values);
        }
        int[] counts = executeBatch(parameters, template, values -> values,
                "Failed to batch update table " + jdbcConfig.tableName);
        return Arrays.stream(counts).map(count -> count == Statement.SUCCESS_NO_INFO ? 1 : count).sum();
    }

    private Object storageKey(Object key) {
        return CalciteValueUtils.toJava(key, columnTypes.get(jdbcConfig.primaryKeyIndex));
    }

    private List<Object> storageValues(Object[] row) {
        List<Object> values = new ArrayList<>(row.length);
        for (int i = 0; i < row.length; i++) {
            values.add(CalciteValueUtils.toJava(row[i], columnTypes.get(i)));
        }
        return values;
    }

    private <T> int[] executeBatch(
            Collection<? extends T> rows,
            JdbcStatement template,
            Function<T, List<?>> parameterMapper,
            String errorMessage
    ) {
        try (Connection connection = getConnection()) {
            connection.setAutoCommit(false);
            try {
                int[] counts;
                try (PreparedStatement statement = connection.prepareStatement(template.getSql())) {
                    for (T row : rows) {
                        template.addToBatch(statement, parameterMapper.apply(row));
                    }
                    counts = statement.executeBatch();
                }
                connection.commit();
                MetricsUtils.recordJdbcAffected(jdbcConfig.tableName, counts);
                return counts;
            } catch (SQLException | RuntimeException failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        } catch (SQLException e) {
            throw new RuntimeException(errorMessage, e);
        }
    }

    private JdbcStatement upsertTemplate() {
        return JdbcSqlBuilder.upsert(jdbcConfig.url, jdbcConfig.tableName, jdbcConfig.fieldSchemas, jdbcConfig.primaryKey);
    }

    private JdbcStatement deleteTemplate() {
        return JdbcSqlBuilder.deleteByPrimaryKey(jdbcConfig.url, jdbcConfig.tableName, jdbcConfig.primaryKey);
    }

    /**
     * Execute a query statement and materialize all rows.
     */
    private List<Object[]> query(JdbcStatement statement, String errorMessage) {
        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(statement.getSql())) {
            statement.bindTo(stmt);
            try (ResultSet rs = stmt.executeQuery()) {
                return parseResultSet(rs);
            }
        } catch (SQLException e) {
            throw new RuntimeException(errorMessage, e);
        }
    }

    /**
     * Execute an update statement (upsert/delete).
     */
    private void update(JdbcStatement statement, String errorMessage) {
        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(statement.getSql())) {
            statement.bindTo(stmt);
            MetricsUtils.recordJdbcAffected(jdbcConfig.tableName, stmt.executeUpdate());
        } catch (SQLException e) {
            throw new RuntimeException(errorMessage, e);
        }
    }

    private List<Object[]> parseResultSet(ResultSet rs) throws SQLException {
        int columnCount = rs.getMetaData().getColumnCount();
        List<Object[]> rows = new ArrayList<>();
        while (rs.next()) {
            Object[] row = new Object[columnCount];
            for (int i = 1; i <= columnCount; i++) {
                SqlTypeName type = columnTypes.get(i - 1);
                Object value;
                switch (type) {
                    case DATE: value = rs.getObject(i, LocalDate.class); break;
                    case TIME: value = rs.getObject(i, LocalTime.class); break;
                    case TIMESTAMP: value = rs.getObject(i, LocalDateTime.class); break;
                    case TIMESTAMP_WITH_LOCAL_TIME_ZONE: value = rs.getObject(i, OffsetDateTime.class); break;
                    default: value = rs.getObject(i);
                }
                row[i - 1] = CalciteValueUtils.toCalcite(value, type);
            }
            rows.add(row);
        }
        return rows;
    }

    private Connection getConnection() throws SQLException {
        if (arrayColumn != null) {
            throw new UnsupportedOperationException("JDBC does not support ARRAY columns: " + arrayColumn);
        }
        return MetricsUtils.measurePoolAcquire("jdbc",
                () -> JdbcDataSourceUtils.getOrCreate(jdbcConfig).getConnection());
    }
}
