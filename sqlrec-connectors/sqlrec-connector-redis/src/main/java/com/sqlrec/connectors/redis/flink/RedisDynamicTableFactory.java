package com.sqlrec.connectors.redis.flink;

import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.utils.FlinkSchemaUtils;
import com.sqlrec.connectors.redis.config.RedisConfig;
import com.sqlrec.connectors.redis.config.RedisOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;

public class RedisDynamicTableFactory implements DynamicTableSinkFactory, DynamicTableSourceFactory {
    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        ResolvedSchema schema = physicalSchema(context);
        return new RedisDynamicTableSink(getRedisConfig(context, schema), schema);
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        ResolvedSchema schema = physicalSchema(context);
        return new RedisDynamicTableSource(getRedisConfig(context, schema), schema);
    }

    // Flink evaluates computed columns itself. Both lookup and sink keys index physical rows.
    private static ResolvedSchema physicalSchema(Context context) {
        ResolvedSchema schema = context.getCatalogTable().getResolvedSchema();
        return new ResolvedSchema(
                schema.getColumns().stream().filter(Column::isPhysical).collect(Collectors.toList()),
                Collections.emptyList(), schema.getPrimaryKey().orElse(null));
    }

    private RedisConfig getRedisConfig(Context context, ResolvedSchema schema) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();

        ConnectorTableMetadata metadata = FlinkSchemaUtils.getConnectorTableMetadata(
                context.getObjectIdentifier().getDatabaseName(),
                context.getObjectIdentifier().getObjectName(),
                context.getCatalogTable().getOptions(), schema);
        return RedisOptions.fromMetadata(metadata);
    }

    @Override
    public String factoryIdentifier() {
        return RedisOptions.CONNECTOR_IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        final Set<ConfigOption<?>> options = new HashSet<>();
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.URL));
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        final Set<ConfigOption<?>> options = new HashSet<>();
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.REDIS_MODE));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.DATA_STRUCTURE));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.FORMAT));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.PROTOBUF_MESSAGE_CLASS_NAME));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.MAX_LIST_SIZE));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.TTL));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.CACHE_TTL));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.MAX_CACHE_SIZE));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.BATCH_SIZE));
        options.add(FlinkSchemaUtils.toFlinkConfigOption(RedisOptions.FLUSH_INTERVAL));
        return options;
    }
}
