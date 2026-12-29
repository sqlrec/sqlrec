package com.sqlrec.connectors.opensearch;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import org.apache.calcite.schema.Table;

public final class OpenSearchTableFactory implements ConnectorTableFactory {
    @Override
    public String getConnectorName() {
        return "opensearch";
    }

    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        return new OpenSearchCalciteTable(metadata);
    }
}
