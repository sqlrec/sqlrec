package com.sqlrec.connectors.filesystem.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.filesystem.config.FileSystemConfig;
import com.sqlrec.connectors.filesystem.config.FileSystemOptions;
import org.apache.calcite.schema.Table;

public class FileSystemCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        FileSystemConfig fileSystemConfig = FileSystemOptions.getFileSystemConfig(metadata.getOptions());
        fileSystemConfig.fieldSchemas = metadata.getFieldSchemas();
        fileSystemConfig.primaryKey = metadata.requireSinglePrimaryKey();
        fileSystemConfig.primaryKeyIndex = metadata.getPrimaryKeyIndex();

        return new FileSystemCalciteTable(fileSystemConfig);
    }

    @Override
    public String getConnectorName() {
        return FileSystemOptions.CONNECTOR_IDENTIFIER;
    }
}
