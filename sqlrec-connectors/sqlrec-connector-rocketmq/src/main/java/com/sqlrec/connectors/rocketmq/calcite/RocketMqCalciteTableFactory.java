package com.sqlrec.connectors.rocketmq.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.rocketmq.RocketMqSinkOptions;
import org.apache.calcite.schema.Table;

public final class RocketMqCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public String getConnectorName() {
        return "rocketmq";
    }

    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        var fields = metadata.getFieldSchemas();
        return new RocketMqCalciteTable(fields, new RocketMqSinkOptions(metadata.getOptions(), fields));
    }
}
