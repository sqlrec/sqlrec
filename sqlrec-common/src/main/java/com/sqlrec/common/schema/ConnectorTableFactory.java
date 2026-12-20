package com.sqlrec.common.schema;

import org.apache.calcite.schema.Table;

/** Creates a Calcite table from the catalog metadata supplied by SQLRec. */
public interface ConnectorTableFactory {
    String getConnectorName();

    Table createTable(ConnectorTableMetadata metadata);
}
