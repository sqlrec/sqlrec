package com.sqlrec.connectors.kafka.calcite;

import com.sqlrec.common.schema.ConnectorTableFactory;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.connectors.kafka.config.KafkaConfig;
import com.sqlrec.connectors.kafka.config.KafkaOptions;
import org.apache.calcite.schema.Table;

public class KafkaCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        KafkaConfig kafkaConfig = KafkaOptions.getKafkaConfig(metadata.getOptions());
        kafkaConfig.fieldSchemas = metadata.getFieldSchemas();
        return new KafkaCalciteTable(kafkaConfig);
    }

    @Override
    public String getConnectorName() {
        return KafkaOptions.CONNECTOR_IDENTIFIER;
    }
}
