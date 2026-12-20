package com.sqlrec.connectors.redis.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.redis.config.RedisOptions;
import org.apache.calcite.schema.Table;

public class RedisCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        return new RedisCalciteTable(RedisOptions.fromMetadata(metadata));
    }

    @Override
    public String getConnectorName() {
        return RedisOptions.CONNECTOR_IDENTIFIER;
    }
}
