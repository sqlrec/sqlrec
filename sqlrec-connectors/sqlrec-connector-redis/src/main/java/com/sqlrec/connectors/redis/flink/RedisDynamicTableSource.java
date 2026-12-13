package com.sqlrec.connectors.redis.flink;

import com.sqlrec.connectors.redis.config.RedisConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.AsyncTableFunctionProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;

import java.util.Arrays;

public class RedisDynamicTableSource implements LookupTableSource {
    private RedisConfig redisConfig;
    private ResolvedSchema tableSchema;

    public RedisDynamicTableSource(RedisConfig redisConfig, ResolvedSchema tableSchema) {
        this.redisConfig = redisConfig;
        this.tableSchema = tableSchema;
    }

    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        int[][] keys = context.getKeys();
        if (keys.length != 1 || keys[0].length != 1 || keys[0][0] != redisConfig.primaryKeyIndex) {
            throw new ValidationException("Redis lookup join requires exactly one lookup key on primary key '"
                    + redisConfig.primaryKey + "' for table '" + redisConfig.database + "." + redisConfig.tableName
                    + "', but received lookup key paths " + Arrays.deepToString(keys));
        }
        return AsyncTableFunctionProvider.of(
                new RedisLookupTableFunction(redisConfig, tableSchema)
        );
    }

    @Override
    public DynamicTableSource copy() {
        return new RedisDynamicTableSource(redisConfig, tableSchema);
    }

    @Override
    public String asSummaryString() {
        return "redis table source";
    }
}
