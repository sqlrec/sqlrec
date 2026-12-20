package com.sqlrec.utils;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.internal.utils.HiveTableUtils;
import org.apache.calcite.schema.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

public class TableFactoryUtils {
    private static final Logger log = LoggerFactory.getLogger(TableFactoryUtils.class);

    public static Table getTableFromHmsTable(org.apache.hadoop.hive.metastore.api.Table tableObj) {
        try {
            String connector = HiveTableUtils.getTableConnector(tableObj);
            if (connector == null) {
                log.info("Table {} has null connector, skip", tableObj.getTableName());
                return null;
            }
            ConnectorTableFactory tableFactory = getTableFactory(connector);
            if (tableFactory != null) {
                Table table = tableFactory.createTable(HiveTableUtils.getConnectorTableMetadata(tableObj));
                if (table instanceof SqlRecTable sqlRecTable) {
                    sqlRecTable.setTableName(
                            SchemaUtils.getRuntimeTableName(tableObj.getDbName(), tableObj.getTableName()));
                }
                return table;
            } else {
                log.info("Table {} connector {} factory is null, skip", tableObj.getTableName(), connector);
            }
        } catch (Exception e) {
            log.error("Error while getting table from hms table {}", tableObj.getTableName(), e);
        }
        return null;
    }

    public static ConnectorTableFactory getTableFactory(String connector) {
        return FactoryHolder.FACTORIES.get(connector);
    }

    private static final class FactoryHolder {
        private static final Map<String, ConnectorTableFactory> FACTORIES = loadFactories();

        private static Map<String, ConnectorTableFactory> loadFactories() {
            Map<String, ConnectorTableFactory> factories = new HashMap<>();
            for (ConnectorTableFactory tableFactory : ServiceLoader.load(ConnectorTableFactory.class)) {
                factories.put(tableFactory.getConnectorName(), tableFactory);
            }
            return Collections.unmodifiableMap(factories);
        }
    }
}
