package com.sqlrec.connectors.jdbc.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.jdbc.config.JdbcConfig;
import com.sqlrec.connectors.jdbc.config.JdbcOptions;
import org.apache.calcite.schema.Table;

public class JdbcCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        JdbcConfig jdbcConfig = JdbcOptions.getJdbcConfig(metadata.getOptions());
        jdbcConfig.database = metadata.getDatabase();
        jdbcConfig.fieldSchemas = metadata.getFieldSchemas();
        jdbcConfig.primaryKey = metadata.requireSinglePrimaryKey();
        jdbcConfig.primaryKeyIndex = metadata.getPrimaryKeyIndex();

        return new JdbcCalciteTable(jdbcConfig);
    }

    @Override
    public String getConnectorName() {
        return JdbcOptions.CONNECTOR_IDENTIFIER;
    }
}
