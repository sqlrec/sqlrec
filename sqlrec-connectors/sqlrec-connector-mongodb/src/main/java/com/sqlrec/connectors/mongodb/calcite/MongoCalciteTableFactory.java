package com.sqlrec.connectors.mongodb.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import com.sqlrec.connectors.mongodb.config.MongoOptions;
import org.apache.calcite.schema.Table;

public class MongoCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        MongoConfig mongoConfig = MongoOptions.getMongoConfig(metadata.getOptions());
        mongoConfig.fieldSchemas = metadata.getFieldSchemas();
        mongoConfig.primaryKey = metadata.requireSinglePrimaryKey();
        mongoConfig.primaryKeyIndex = metadata.getPrimaryKeyIndex();

        return new MongoCalciteTable(mongoConfig);
    }

    @Override
    public String getConnectorName() {
        return MongoOptions.CONNECTOR_IDENTIFIER;
    }
}
