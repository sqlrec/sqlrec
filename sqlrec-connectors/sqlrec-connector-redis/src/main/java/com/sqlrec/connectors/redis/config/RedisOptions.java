package com.sqlrec.connectors.redis.config;

import com.sqlrec.common.config.ConfigOption;
import com.sqlrec.common.schema.ConnectorTableMetadata;

import java.util.Arrays;
import java.util.Map;

public class RedisOptions {
    public static final String CONNECTOR_IDENTIFIER = "redis";

    public static final String CLUSTER_MODE = "cluster";
    public static final String SINGLE_MODE = "single";

    public static final String JSON_DATA_STRUCTURE = "json";
    public static final String LIST_DATA_STRUCTURE = "list";
    public static final String STRING_DATA_STRUCTURE = "string";

    public static final String JSON_FORMAT = "json";
    public static final String PROTOBUF_FORMAT = "protobuf";

    public static final ConfigOption<String> URL = new ConfigOption<>(
            "url",
            null,
            "url for lettuce client like redis://password@127.0.0.1:6379/0",
            null,
            String.class
    );

    public static final ConfigOption<String> REDIS_MODE = new ConfigOption<>(
            "redis-mode",
            SINGLE_MODE,
            "redis-mode for connect to redis",
            Arrays.asList(CLUSTER_MODE, SINGLE_MODE),
            String.class
    );

    public static final ConfigOption<String> DATA_STRUCTURE = new ConfigOption<>(
            "data-structure",
            JSON_DATA_STRUCTURE,
            "data-structure for redis, can be json, list or string",
            Arrays.asList(JSON_DATA_STRUCTURE, LIST_DATA_STRUCTURE, STRING_DATA_STRUCTURE),
            String.class
    );

    public static final ConfigOption<String> FORMAT = new ConfigOption<>(
            "format",
            JSON_FORMAT,
            "Redis value format: json or protobuf",
            Arrays.asList(JSON_FORMAT, PROTOBUF_FORMAT),
            String.class
    );

    public static final ConfigOption<String> PROTOBUF_MESSAGE_CLASS_NAME = new ConfigOption<>(
            "protobuf.message-class-name",
            null,
            "Full name of the generated Protobuf message class",
            null,
            String.class
    );

    public static final ConfigOption<Integer> MAX_LIST_SIZE = new ConfigOption<>(
            "max-list-size",
            0,
            "max list size for redis list, default is 0 means no limit",
            null,
            Integer.class
    );

    public static final ConfigOption<Integer> TTL = new ConfigOption<>(
            "ttl",
            3600 * 24 * 30,
            "ttl for redis key(seconds), default is 30 day",
            null,
            Integer.class
    );

    public static final ConfigOption<Integer> CACHE_TTL = new ConfigOption<>(
            "cache-ttl",
            30,
            "ttl for local cache(seconds), 0 means no cache",
            null,
            Integer.class
    );

    public static final ConfigOption<Integer> MAX_CACHE_SIZE = new ConfigOption<>(
            "max-cache-size",
            100000,
            "max cache size for local cache",
            null,
            Integer.class
    );

    public static final ConfigOption<Integer> BATCH_SIZE = new ConfigOption<>(
            "batch-size",
            1000,
            "batch size for sink writes, buffered records are flushed to redis when the buffer reaches this size",
            null,
            Integer.class
    );

    public static final ConfigOption<Long> FLUSH_INTERVAL = new ConfigOption<>(
            "flush-interval",
            1L,
            "flush interval for sink buffer(seconds), buffered records are flushed at least once per interval",
            null,
            Long.class
    );

    public static RedisConfig fromMetadata(ConnectorTableMetadata metadata) {
        RedisConfig config = getRedisConfig(metadata.getOptions());
        config.database = metadata.getDatabase();
        config.tableName = metadata.getTableName();
        config.fieldSchemas = metadata.getFieldSchemas();
        config.primaryKey = metadata.requireSinglePrimaryKey();
        config.primaryKeyIndex = metadata.getPrimaryKeyIndex();
        return config;
    }

    static RedisConfig getRedisConfig(Map<String, String> options) {
        RedisConfig redisConfig = new RedisConfig();
        redisConfig.url = URL.getValue(options);
        redisConfig.redisMode = REDIS_MODE.getValue(options);
        redisConfig.dataStructure = DATA_STRUCTURE.getValue(options);
        redisConfig.format = FORMAT.getValue(options);
        redisConfig.protobufMessageClassName = PROTOBUF_MESSAGE_CLASS_NAME.getValueOrNull(options);
        if (PROTOBUF_FORMAT.equals(redisConfig.format)) {
            if (redisConfig.protobufMessageClassName == null
                    || redisConfig.protobufMessageClassName.trim().isEmpty()) {
                throw new IllegalArgumentException(
                        "protobuf.message-class-name is required when format is protobuf");
            }
            if (STRING_DATA_STRUCTURE.equals(redisConfig.dataStructure)) {
                throw new IllegalArgumentException(
                        "format protobuf is not supported with data-structure string");
            }
        }
        redisConfig.maxListSize = MAX_LIST_SIZE.getValue(options);
        redisConfig.ttl = TTL.getValue(options);
        redisConfig.cacheTtl = CACHE_TTL.getValue(options);
        redisConfig.maxCacheSize = MAX_CACHE_SIZE.getValue(options);
        redisConfig.batchSize = BATCH_SIZE.getValue(options);
        redisConfig.flushInterval = FLUSH_INTERVAL.getValue(options);

        return redisConfig;
    }
}
