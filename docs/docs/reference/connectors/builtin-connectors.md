# 内置 Connectors

本文档介绍 SQLRec 内置的数据连接器及其使用方法。

## 概述

SQLRec 提供了多种内置连接器，用于连接不同的数据存储系统。连接器支持的查询和写入能力取决于数据源类型。

如果还不熟悉数据源的创建和使用方式，请先阅读[接入数据源](../../guides/data-sources.md)。

### 扫描过滤

JDBC、MongoDB 和 Milvus 扫描表时会翻译传入的全部过滤条件。任一条件无法翻译，连接器会在查询数据源前抛出 `UnsupportedOperationException`。这也适用于 `AND`、`OR`、`NOT` 内的子条件。没有传入过滤条件时，仍可扫描整张表。

如果相关子查询的扫描条件仍引用外层行（如 `i.category = p.category` 中的 `p.category`），SQLRec 会保留完整条件。连接器无法解析该引用时会直接报错。

普通查询仍由 Calcite 复核完整条件。非主键 KV JOIN 直接使用连接器的扫描结果，查询异常仍按 [`IGNORE_JOIN_QUERY_EXCEPTION`](../../guides/exception-recovery.md) 处理。

### 查询缓存

Redis、JDBC、MongoDB 和 OpenSearch 支持主键查询缓存，`cache-ttl` 控制过期时间，`max-cache-size` 控制容量；任一参数设为 0 即关闭。SQLRec 之外的写入要等 TTL 才会被当前缓存看到，需要更及时的数据时可缩短 TTL 或关闭缓存。

对需要执行 UPDATE、DELETE，或为写语句提供源数据的表，建议在表定义中将 `cache-ttl` 或 `max-cache-size` 设为 `0`。写语句会按通常的规则读取缓存，因此缓存中的旧行可能影响 WHERE 选行和 SET 表达式取值。并发读取也可能在一次写入清理缓存后重新放入旧值。关闭缓存后，选行到写回之间仍可能遇到并发变化。

查询缓存用于复用存储查询结果，与当前执行过程的 `CACHE TABLE` 不同。以 `id` 为主键，常见查询路径如下：

| 查询条件 | Redis / OpenSearch | JDBC / MongoDB |
| --- | --- | --- |
| `WHERE id = 1` | 主键缓存 | 主键缓存 |
| `WHERE id = 1 AND status = 'active'` | 先按主键取候选行，再过滤 | 复合条件扫描，不使用主键缓存 |
| `WHERE status = 'active'` | 不支持全表扫描 | 按条件扫描，不使用主键缓存 |

右表按主键关联的 KV Join 也使用这层缓存；非主键查找、Milvus、Filesystem 和 Flink Redis Lookup 不使用它。

SQLRec 通过表执行写入时会使相关主键缓存失效。DDL 刷新会保留定义未变化的表及其缓存；显式 `FLUSH` 则使 Connector 表对象失效，后续访问重新创建。Filesystem 会重新读取文件，运行时内存写入随之重置，会话中的 `CACHE TABLE` 保留。详见 [FLUSH](../sql.md#flush)。

## 内置连接器

### 1. Redis Connector

Redis 连接器用于连接 Redis 数据库，支持键值存储和查询。

**连接器标识符**：`redis`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `url` | String | - | Redis 连接 URL，格式：`redis://password@host:port/db` |
| `redis-mode` | String | `single` | Redis 模式，可选值：`single`（单机）、`cluster`（集群） |
| `data-structure` | String | `json` | 数据结构，可选值：`json`、`list`、`string` |
| `format` | String | `json` | Value 格式，可选值：`json`、`protobuf` |
| `protobuf.message-class-name` | String | - | Protobuf generated Message 类全名；`format = protobuf` 时必填 |
| `max-list-size` | Integer | 0 | List 最大长度，0 表示无限制 |
| `ttl` | Integer | 2592000 | Key 过期时间（秒），默认 30 天 |
| `cache-ttl` | Integer | 30 | 本地缓存过期时间（秒），0 表示不缓存 |
| `max-cache-size` | Integer | 100000 | 本地缓存最大主键条目数，0 表示不缓存 |

**使用示例**：

```sql
CREATE TABLE user_table (
  id BIGINT,
  name STRING,
  country STRING,
  age INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'redis',
  'url' = 'redis://localhost:6379/0'
);

CREATE TABLE user_interest_category1 (
  user_id BIGINT,
  category1 STRING,
  score FLOAT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'redis',
  'data-structure' = 'list',
  'url' = 'redis://localhost:6379/0'
);

CREATE TABLE user_proto (
  `value` STRING,
  PRIMARY KEY (`value`) NOT ENFORCED
) WITH (
  'connector' = 'redis',
  'url' = 'redis://localhost:6379/0',
  'format' = 'protobuf',
  'protobuf.message-class-name' = 'com.google.protobuf.StringValue'
);
```

**注意事项**：
- 查询必须包含主键等值条件（如 `WHERE user_id = 42`）；取回该键下的数据后，还可按其他列过滤，不支持全表扫描
- 使用本地缓存可以显著提升查询性能
- `list` 模式下，主键是 Redis 列表的索引键，不要求行唯一；同一个键可以保存多条记录。`INSERT` 将新行写到列表头部，`max-list-size` 限制写入后的列表长度
- `list` 模式的 `UPDATE` 按查询条件选中旧行，每条旧行只移除列表中一条完全相同的记录，再将新行写入列表头部；修改主键时，新行写到新键下。旧行已不存在时不会补插新行
- `list` 模式的 `DELETE` 会移除与选中行完全相同的所有列表记录；`UPDATE` 则为每条选中的旧行移除一个匹配项。`UPDATE` 的移除和写入是多条 Redis 命令，不保证原子性
- `json` 和 `string` 模式下，`UPDATE` 可以修改主键，Redis Cluster 也支持跨槽。SQLRec 用独立命令先写新键并设置 TTL，再删除旧键。目标键已存在时会报错。两步之间可以观察到新旧键同时存在，删旧失败时两个键可能都会保留
- Protobuf 格式要求 generated Message 类位于 SQLRec 和 Flink 运行时 classpath
- `format = protobuf` 不支持与 `data-structure = string` 组合使用

### 2. Milvus Connector

Milvus 连接器用于连接 Milvus 向量数据库，支持向量相似度检索。

**连接器标识符**：`milvus`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `url` | String | - | Milvus 服务器地址 |
| `token` | String | - | Milvus 认证令牌 |
| `database` | String | `default` | 数据库名称 |
| `collection` | String | - | 集合名称 |
| `batch-size` | Integer | 4096 | 批量写入（bulk insert）的批次大小 |
| `pool.max-idle-per-key` | Integer | 10 | 连接池中每个 key 的最大空闲连接数 |
| `pool.max-total-per-key` | Integer | 100 | 连接池中每个 key 的最大连接总数 |
| `pool.max-total` | Integer | 100 | 连接池最大连接总数 |
| `pool.max-block-wait-duration` | Long | 5 | 从连接池获取连接的最大阻塞等待时间（秒） |
| `pool.min-evictable-idle-duration` | Long | 10 | 连接池中连接的最小可驱逐空闲时长（秒） |
| `flush-interval` | Long | 1 | Flink sink 收到新记录时检查的刷新间隔（秒）；满批、checkpoint 或关闭时也会刷新，空闲时不自动刷新 |
| `rpc-deadline-ms` | Long | 30000 | Milvus gRPC 调用的超时时间（毫秒），0 表示不限制 |

**使用示例**：

```sql
CREATE TABLE item_embedding (
  id BIGINT,
  embedding ARRAY<FLOAT>,
  name STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'milvus',
  'url' = 'http://localhost:19530',
  'token' = 'root:Milvus',
  'database' = 'default',
  'collection' = 'item_embedding'
);
```

**注意事项**：
- 向量检索的过滤条件支持嵌套的 `AND`、`OR`、`NOT`、`NOT LIKE`、数组反向过滤和 `CARDINALITY(d.tags)`。
- Milvus 2.6 支持单个字段和绑定值之间的一次算术运算，例如 `d.price - q.coupon <= q.budget`。嵌套算术和两个商品字段间的算术运算会在规划时被拒绝。
- 向量搜索需要指定向量字段和查询向量
- 支持投影列优化，只返回需要的列

### OpenSearch Connector {#opensearch}

OpenSearch 连接器将已有索引映射为只读表。按主键查询和主键 Join 使用 `_mget`，全文检索使用 `_search`。建表只注册映射，不创建索引。连接器不支持全表扫描、非主键扫描或写入。

**建表与主键查询**

```sql
CREATE TABLE articles (
  id BIGINT,
  title STRING,
  body STRING,
  lang STRING,
  tags ARRAY<STRING>,
  published BIGINT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'opensearch',
  'url' = 'http://localhost:9200',
  'index' = 'sqlrec_articles'
);

SELECT id, title FROM articles WHERE id = 101;
```

`_source` 必须包含声明的单列主键，主键值转为字符串后必须与 `_id` 相同。例如，`id` 为 101 的文档必须使用 `"101"` 作为 `_id`。列名对应 `_source` 的顶层字段。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `connector` | 必填 | 固定为 `opensearch` |
| `url` | 必填 | HTTP 或 HTTPS 服务地址，不含索引名、凭据或查询参数 |
| `index` | 必填 | 单个索引名，不支持通配符 |
| `username`、`password` | 均省略 | HTTP Basic 认证，两个参数必须同时提供或同时省略 |
| `timeout-ms` | `10000` | 单次 HTTP 请求的超时毫秒数，必须为正数 |
| `max-cache-size` | `0` | 本地主键缓存容量，默认关闭 |
| `cache-ttl` | `30` | 主键缓存写入后的有效秒数，设为 0 则关闭缓存 |

全文检索不使用主键缓存。匹配字段通常映射为 `text`，精确过滤字段可使用 `keyword`，排序字段需支持 OpenSearch 排序。参见[文本检索函数与示例](../udf/scalar-functions.md#text-search)和[可选部署步骤](../../operations/deployment.md#opensearch)。

文本检索中的普通比较和正向数组包含使用索引查询。字段间比较、嵌套算术、`LOWER`、`UPPER`、`TRIM`、`CHAR_LENGTH`、`COALESCE`、`CASE`、常用数值和字符串类型转换、数组长度等表达式使用参数化 Painless 脚本。脚本在 `bool.filter` 内执行，取 Top K 前完成过滤，保留原文本评分。商品数组反向过滤也会检查原始数组，以区分空数组和缺失字段。

这些表达式要求索引保留 `_source`，集群允许执行内联 Painless 评分脚本及[高开销查询](https://docs.opensearch.org/latest/query-dsl/specialized/script-score/)。读取原始文档有额外开销，高频过滤可考虑将计算结果提前写入索引。

### 3. Kafka Connector

Kafka 连接器用于连接 Apache Kafka 消息队列，支持消息写入。

**连接器标识符**：`kafka`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `properties.bootstrap.servers` | String | - | Kafka Broker 地址 |
| `topic` | String | - | Kafka Topic 名称 |
| `format` | String | `json` | 消息格式，可选值：`json`、`protobuf` |
| `protobuf.message-class-name` | String | - | Protobuf generated Message 类全名；`format = protobuf` 时必填 |
| `properties.producer.linger.ms` | Integer | 5000 | 批量发送等待时间（毫秒） |

**使用示例**：

```sql
CREATE TABLE rec_log_kafka (
  user_id BIGINT,
  item_id BIGINT,
  item_name STRING,
  rec_reason STRING,
  req_time BIGINT,
  req_id STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'rec_log',
  'properties.bootstrap.servers' = 'localhost:9092',
  'format' = 'json'
);
```

**注意事项**：
- Kafka 连接器主要用于消息写入，不支持查询操作
- `linger.ms` 参数控制批量发送，较大的值可以提高吞吐量但增加延迟
- Protobuf 格式要求 generated Message 类位于 SQLRec 运行时 classpath

### RocketMQ Connector

SQLRec 使用 `rocketmq` 连接器向 RocketMQ 5.x 写入普通、延迟和定时 JSON 消息。

```bash
bash deploy/rocketmq/deploy.sh
bash deploy/rocketmq/create-topic.sh order-events NORMAL
bash deploy/rocketmq/create-topic.sh order-timeout DELAY
```

RocketMQ 单独部署，默认包含一个 NameServer 和一个 Broker。`bash bin/test.sh -all` 会自动部署 RocketMQ 供集成测试使用。`bash deploy/rocketmq/uninstall.sh` 会删除工作负载、Service 和 `rocketmq-store` PVC。底层卷是否删除取决于存储类的回收策略。

集群内同命名空间使用 `rocketmq-namesrv:9876`，跨命名空间使用完整 Service DNS 名称。集群外将 `rocketmq.client.endpoints` 设置为 `<ROCKETMQ_EXTERNAL_HOST>:30045`。`ROCKETMQ_EXTERNAL_HOST` 默认取 `NODE_IP`，需要能从集群内和集群外访问。NameServer 返回这个主机的 Broker 地址，默认 Broker NodePort 为 `30048`，VIP NodePort 为 `30046`。可在部署时覆盖 `ROCKETMQ_NAMESRV_PORT` 和 `ROCKETMQ_BROKER_PORT`，VIP 端口始终比 Broker 端口小 2。

```sql
CREATE TABLE order_timeout (
  order_id BIGINT,
  delay_ms BIGINT
) WITH (
  'connector' = 'rocketmq',
  'rocketmq.client.endpoints' = 'rocketmq-namesrv:9876',
  'rocketmq.sink.topic' = 'order-timeout',
  'rocketmq.sink.group' = 'order-timeout-writers',
  'rocketmq.sink.delay-ms.column' = 'delay_ms',
  'format' = 'json'
);

INSERT INTO order_timeout VALUES (1001, 30000);
```

| 选项 | 行为 |
|------|------|
| `rocketmq.sink.delay-ms.column` | `BIGINT` 物理列，填相对发送时刻的延迟毫秒数。使用 `DELAY` Topic。 |
| `rocketmq.sink.deliver-at.column` | `BIGINT` 物理列，填 Unix 毫秒时间戳。使用 `DELAY` Topic。 |
| 省略两个时间选项 | 立即发送。使用 `NORMAL` Topic。 |

两个时间选项互斥。SQLRec 在加载 connector 表时校验配置。时间列会保留在 JSON 消息体中。`NULL`、非正值和超过未来 24 小时的投递时间会报错。已到期的绝对时间会由 Broker 立即投递，实际可见时间受 Broker 的定时精度影响。

SQLRec 逐条等待 Broker 确认。多行写入失败时，已经确认的消息可能已投递。

### 4. JDBC Connector

JDBC 连接器用于连接关系型数据库（如 PostgreSQL、MySQL 等），支持 SQL 查询和数据写入。

**连接器标识符**：`jdbc`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `url` | String | - | JDBC 连接 URL，例如 `jdbc:postgresql://host:port/db` |
| `table-name` | String | - | JDBC 表名 |
| `username` | String | `""` | 数据库用户名 |
| `password` | String | `""` | 数据库密码 |
| `driver` | String | `""` | JDBC 驱动类名，例如 `org.postgresql.Driver` |
| `schema` | String | `""` | 数据库 Schema 名称（如 PostgreSQL 的 schema） |
| `max-cache-size` | Integer | 100000 | 本地缓存最大主键条目数，0 表示不缓存 |
| `cache-ttl` | Integer | 30 | 本地缓存过期时间（秒），0 表示不缓存 |
| `connection.pool.size` | Integer | 0 | 连接池最大连接数（HikariCP maximumPoolSize），0 表示使用默认值 |
| `connection.pool.min-idle` | Integer | 0 | 连接池最小空闲连接数，0 表示使用默认值 |
| `connection.pool.idle-timeout` | Long | 0 | 连接池空闲超时时间（秒），0 表示使用默认值 |
| `connection.pool.max-lifetime` | Long | 0 | 连接池连接最大生命周期（秒），0 表示使用默认值 |
| `connection.pool.connection-timeout` | Long | 0 | 连接池连接超时时间（秒），0 表示使用默认值 |
| `connection.pool.validation-timeout` | Long | 0 | 连接池验证超时时间（秒），0 表示使用默认值 |
| `connection.pool.keepalive-time` | Long | 0 | 连接池保活时间（秒），0 表示使用默认值 |
| `connection.pool.pool-name` | String | `""` | 连接池名称 |
| `jdbc.properties.*` | String | - | 自定义 JDBC 属性，前缀 `jdbc.properties.` 后的部分作为属性名 |

**使用示例**：

```sql
CREATE TABLE user_profile (
  id BIGINT,
  name STRING,
  age INT,
  country STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://localhost:5432/mydb',
  'table-name' = 'user_profile',
  'username' = 'postgres',
  'password' = 'postgres',
  'driver' = 'org.postgresql.Driver'
);
```

**注意事项**：
- JDBC 连接器支持复杂过滤条件，不仅限于主键相等过滤
- PostgreSQL、MySQL、H2 的保留字及特殊字符标识符会自动加引号；声明名称必须与数据库实际名称一致，尤其是带引号名称的大小写
- H2 Upsert 按声明列名写入，支持声明列与物理列顺序不同、只声明部分列
- JDBC 连接器暂不支持映射 `ARRAY` 列
- 支持 Upsert 操作，根据主键自动判断插入或更新
- JDBC 批量写入按批提交，批内失败会回滚。`UPDATE` 按旧主键定位原行，写入 SET 指定的列。可以修改主键，数据库会检查唯一约束及外键
- 可通过 `jdbc.properties.*` 前缀传递自定义 JDBC 属性

### 5. MongoDB Connector

MongoDB 连接器用于连接 MongoDB 文档数据库，支持文档查询和数据写入。

**连接器标识符**：`mongodb`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `uri` | String | - | MongoDB 连接 URI，例如 `mongodb://host:port` |
| `database` | String | - | 数据库名称 |
| `collection` | String | - | 集合名称 |
| `max-cache-size` | Integer | 100000 | 本地缓存最大主键条目数，0 表示不缓存 |
| `cache-ttl` | Integer | 30 | 本地缓存过期时间（秒），0 表示不缓存 |

**使用示例**：

```sql
CREATE TABLE user_behavior (
  event_id BIGINT,
  user_id BIGINT,
  item_id BIGINT,
  action STRING,
  `timestamp` BIGINT,
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mongodb://localhost:27017',
  'database' = 'recommendation',
  'collection' = 'user_behavior'
);
```

**注意事项**：
- MongoDB 连接器支持复杂过滤条件，包括 AND、OR、等于、不等于、大于、小于等
- 比较列和时间常量时，`DATE` 按 UTC 自然日匹配，`TIME` 只比较当天的毫秒数，时间戳按 BSON Date 的毫秒值比较。暂不支持两列之间的 `DATE` 或 `TIME` 比较。
- Upsert 操作基于主键自动判断插入或更新
- `UPDATE` 按旧主键匹配文档，`$set` 只包含 SQL SET 指定的字段。可以修改普通字段上的查找键。MongoDB 原生 `_id` 保持不变。批内失败时，之前成功的写入可能已经生效
- 行为记录使用 `event_id` 作为主键；若改用 `user_id`，同一用户的后续写入会替换已有记录

### 6. Filesystem Connector

Filesystem 连接器用于读取本地文件系统中的数据文件，支持 CSV 和 JSON 格式。

**连接器标识符**：`filesystem`

**配置参数**：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `path` | String | - | 文件路径，支持 `file:///` 前缀，例如 `file:///path/to/data.csv` |
| `format` | String | `csv` | 文件格式，可选值：`csv`、`json` |

**使用示例**：

```sql
-- CSV 格式
CREATE TABLE user_profile (
  id INT,
  name STRING,
  age INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'filesystem',
  'path' = '/data/users.csv',
  'format' = 'csv'
);

-- JSON 格式
CREATE TABLE product_info (
  id INT,
  name STRING,
  price INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'filesystem',
  'path' = '/data/products.json',
  'format' = 'json'
);

-- 不指定路径，初始化为空表
CREATE TABLE temp_table (
  id INT,
  name STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'filesystem'
);

-- 同一用户可以有多条兴趣记录
CREATE TABLE user_interest (
  user_id BIGINT,
  category STRING,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'filesystem',
  'path' = '/data/user_interest.csv'
);
```

**注意事项**：
- CSV 文件的第一个非空白记录为表头，会被自动跳过；数据按列位置匹配声明的字段，不按表头名称重排
- CSV 文件支持双引号字段、字段内逗号、双引号转义及引号内换行；跳过空行和仅含空白的单字段记录
- JSON 文件支持数组格式 `[{...}, {...}]` 和单对象格式 `{...}`
- 数据写入操作仅修改内存中的数据，不会写回到文件系统
- 如果路径不存在或格式无效，表会被初始化为空表，不会抛出异常
- 加载 CSV/JSON 时保留同键的全部记录；写入会追加到该键的列表头部，删除按整行内容匹配并移除全部相同记录
- `UPDATE` 按查询条件选中旧行，并逐行替换；更新查找键时，其他同键记录仍会保留
- 仍需声明单列主键，但它只是查找键，不要求每行唯一
