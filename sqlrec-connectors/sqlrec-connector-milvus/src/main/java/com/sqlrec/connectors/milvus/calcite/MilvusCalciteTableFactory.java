package com.sqlrec.connectors.milvus.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.milvus.config.MilvusOptions;
import org.apache.calcite.schema.Table;

public class MilvusCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        return new MilvusCalciteTable(MilvusOptions.fromMetadata(metadata));
    }

    @Override
    public String getConnectorName() {
        return MilvusOptions.CONNECTOR_IDENTIFIER;
    }
}
