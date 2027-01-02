# 自定义 Connector

自定义 Connector 用于把新的存储系统接入 SQLRec。一个完整实现通常包含：

1. 配置项和解析后的配置对象；
2. 对外部系统进行读写的 Handler/Client；
3. Calcite Table 实现；
4. `ConnectorTableFactory` 工厂；
5. Java SPI 注册文件。

选一个能力接近的内置模块，参考它如何组织工厂、Table 和 Handler。第三方 Connector 应使用 `sqlrec-common` 的公开接口和 Calcite API，避免依赖 SQLRec 的内部实现。

## 选择参考实现

| 需求 | 建议参考 |
|------|----------|
| 主键查询、本地缓存 | `sqlrec-connector-redis` |
| 关系数据库、复杂过滤下推 | `sqlrec-connector-jdbc` |
| 文档数据库 | `sqlrec-connector-mongodb` |
| 向量检索 | `sqlrec-connector-milvus` |
| 文本检索 | `sqlrec-connector-opensearch` |
| 只写数据 | `sqlrec-connector-kafka` |
| 最小的可读写 KV 实现 | `sqlrec-connector-filesystem` |

## 选择 Table 能力

### SqlRecTable

`SqlRecTable` 是最小基类。如果数据源不适合主键访问，可以继承该类，再按需实现 Calcite 的 `ScannableTable`、`FilterableTable` 或 `ModifiableTable`。Kafka Connector 就属于这类实现。

### SqlRecKvTable

需要主键批量查询、过滤和写入时，继承 `SqlRecKvTable`。必须实现：

```java
protected Enumerable<Object[]> scanImpl(List<RexNode> filters);

public Map<Object, List<Object[]>> getByPrimaryKeyImpl(
    Set<Object> keySet
);

public RelDataType getRowType(RelDataTypeFactory typeFactory);

public Collection getModifiableCollection();

public int getPrimaryKeyIndex();
```

`scanImpl()` 必须执行传入的全部过滤条件。无法支持其中任何一个条件时，在查询前抛出 `UnsupportedOperationException`。非主键 KV JOIN 会直接使用返回的行，忽略条件会导致错误匹配。

`getByPrimaryKeyImpl()` 应一次批量查询所有 key，避免为每个 key 单独建立网络请求。返回类型中的 `List<Object[]>` 允许一个查找键对应多行；若数据源允许同键多行，应保留全部匹配记录，不要按主键去重。

如果数据源只支持主键过滤，保持 `onlyFilterByPrimaryKey()` 的默认值。如果能够正确处理更复杂的过滤，可以像 JDBC 或 MongoDB Connector 一样覆盖它。

### VectorSearchable

支持向量检索的 Table 额外实现：

```java
public interface VectorSearchable extends org.apache.calcite.schema.Table {
    String getTableName();

    void validateFilter(RexNode condition);

    List<VectorSearchResult> searchByEmbeddingImpl(
        VectorSearchRequest request
    );
}
```

`VectorSearchable` 是 Calcite Table 的可选能力接口。实现者需要提供 `getTableName()` 和 Table 的表结构方法，供公共检索包装逻辑进行类型转换、记录日志和指标；不要求继承 `SqlRecTable`。当前 Milvus Table 继承 `SqlRecKvTable`，已有基类和实现提供这些方法。

### TextSearchable

OpenSearch 表继承 `SqlRecKvTable` 处理主键查询，并实现 `TextSearchable` 支持[文本检索](../reference/udf/scalar-functions.md#text-search)。下面列出需要实现的方法。

```java
public interface TextSearchable extends org.apache.calcite.schema.Table {
    String getTableName();
    void validateTextSearch(RexNode condition, List<RexNode> projects,
                            List<RelFieldCollation> orderBy);
    List<TextSearchResult> searchByTextImpl(TextSearchRequest request);
}
```

`TextSearchRequest` 包含绑定后的过滤条件、额外计算表达式（`getProjects()`）、排序键和 Top K。评分比较保留在过滤条件中。右表有 N 列时，过滤和排序中的列号 `N + i` 表示第 i 个额外表达式。先应用全部过滤和排序再取 Top K。`TextSearchResult.row` 按表结构返回文档列，`values` 按表达式顺序返回结果，包括仅用于过滤或排序的表达式。

### 绑定检索参数

文本检索通过 `validateTextSearch` 校验过滤、表达式和排序的组合。向量检索使用 `validateFilter`。规划阶段要检查所有分支，遇到无法下推的条件应抛出 `IllegalArgumentException`。向量表的默认实现拒绝带过滤条件的检索。

迁移已有连接器时，用 `request.getFilter()` 取得 `BoundFilter`。原来的 `getLeftRow()` 和 `getFilterCondition()` 已移除。SQLRec 按行绑定请求参数并化简布尔条件。

- 执行过滤时使用 `filter.getCondition()`，为 `null` 时无需过滤。
- `text_match`、`text_match_all` 和 `text_match_phrase` 各自指定匹配模式。命中时返回正的 `DOUBLE` 分数，未命中时返回 0。
- `RexInputRef` 从 0 开始，先引用右表字段，再引用额外计算列。
- `RexDynamicParam` 和常量通过 `filter.value(node)` 取值，额外表达式和过滤使用同一组参数。数组保持为列表。

## 实现步骤

### 1. 定义配置

```java
public final class ExampleOptions {
    public static final String CONNECTOR_IDENTIFIER = "example";

    public static final ConfigOption<String> URL = new ConfigOption<>(
        "url",
        null,
        "Example server URL",
        null,
        String.class
    );

    private ExampleOptions() {
    }
}
```

建议将建表属性解析到独立的配置类。配置类除了 Connector 自身的字段，通常还需保存：

```java
public List<FieldSchema> fieldSchemas;
public String primaryKey;
public Integer primaryKeyIndex;
```

对必填参数在建表时就抛出清晰错误，不要等到第一次查询时才失败。

### 2. 实现数据访问层

把 SDK、连接池、序列化和重试放在 Handler 或 Client 中，不要把所有外部存储逻辑写进 Calcite Table。数据访问层至少应覆盖：

- 批量主键读取；
- 扫描或可下推过滤；
- 批量写入/Upsert 和删除（如果支持）；
- 类型转换、`NULL` 值和资源释放；
- 超时、可重试错误和永久错误的区分。

### 3. 实现 Table

使用 `sqlrec-common` 提供的 `DataTypeUtils.getRelDataType()` 将工厂传入的 `List<FieldSchema>` 转成 Calcite 行类型。它与内置 Connector 使用相同的 SQL 类型解析规则，包括 `DECIMAL` 精度、`ARRAY` 和 `MAP` 的嵌套类型及 `NOT NULL` 约束。Handler 返回的每个 `Object[]` 都应与 `config.fieldSchemas` 的列顺序一致。

```java
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.utils.DataTypeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ExampleCalciteTable extends SqlRecKvTable {
    private final ExampleConfig config;
    private final ExampleHandler handler;

    public ExampleCalciteTable(ExampleConfig config) {
        this.config = config;
        this.handler = new ExampleHandler(config);
        initCache(config.maxCacheSize, config.cacheTtlSeconds);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return DataTypeUtils.getRelDataType(typeFactory, config.fieldSchemas);
    }

    @Override
    public int getPrimaryKeyIndex() {
        return config.primaryKeyIndex;
    }

    @Override
    public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keys) {
        return handler.batchGet(keys);
    }

    @Override
    protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
        return Linq4j.asEnumerable(handler.scan(filters));
    }

    @Override
    public Collection getModifiableCollection() {
        return new ExampleCollection(this, handler);
    }
}
```

示例省略了存储相关的实现。`ExampleCollection` 需继承 `SqlRecCollection` 并实现写入和删除。实现 Handler 时可按需使用 `com.sqlrec.common.utils` 中的工具。

| 场景 | 工具 |
|------|------|
| 将批量查询结果按主键分组，保留同键的所有行 | `RowTransformUtils.groupRowsByKey(rows, config.primaryKeyIndex)` |
| 在 Java 和 Calcite 之间转换日期和时间 | `CalciteValueUtils.toCalcite()`、`CalciteValueUtils.toJava()` |
| 从单个等值条件中提取主键值 | `FilterUtils.extractPrimaryKeyValue()` |
| 按表结构编解码 JSON 或 Protobuf | `JsonRows`、`ProtobufRowCodec` |

实现 Flink Sink 时，`com.sqlrec.common.connector.ChangelogBatchBuffer` 可按顺序缓冲连续的写入或删除操作。由 Sink 线程调用 `flushIfDue()` 检查刷新间隔，并在 checkpoint 和关闭时调用 `flush()`。

### 4. 实现工厂

```java
public final class ExampleCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        ExampleConfig config = ExampleOptions.getConfig(metadata.getOptions());
        config.fieldSchemas = metadata.getFieldSchemas();
        config.primaryKey = metadata.requireSinglePrimaryKey();
        config.primaryKeyIndex = metadata.getPrimaryKeyIndex();
        return new ExampleCalciteTable(config);
    }

    @Override
    public String getConnectorName() {
        return ExampleOptions.CONNECTOR_IDENTIFIER;
    }
}
```

SQLRec 将目录中的表定义转换为 `ConnectorTableMetadata`，包含库名、表名、`WITH` 属性、字段和主键列。需要单列主键的 Connector 使用 `requireSinglePrimaryKey()` 和 `getPrimaryKeyIndex()`。无需主键的 Connector 可以直接使用属性与字段。

### 5. 注册 SPI

创建文件：

```text
src/main/resources/META-INF/services/com.sqlrec.common.schema.ConnectorTableFactory
```

内容为工厂实现类的全限定名：

```text
com.example.sqlrec.connector.ExampleCalciteTableFactory
```

将 Connector JAR 和运行时依赖放入 SQLRec classpath 并重启所有实例。

## 线程安全和连接管理

Table 实例会在多个查询之间共享。因此：

- 不要把当前查询的 filters、返回行或分页状态保存为 Table 成员变量。
- 客户端必须是线程安全的，或由连接池管理。
- 尽量在相同连接配置的表之间复用客户端/连接池。
- 为连接、查询和写入设置有界超时，避免阻塞 SQLRec 执行线程。
- 启用 `SqlRecKvTable` 本地缓存前，先确认过期时间和数据一致性要求。

## 建议的项目结构

```text
sqlrec-connector-example/
├── pom.xml
└── src/main/
    ├── java/com/example/sqlrec/connector/
    │   ├── ExampleOptions.java
    │   ├── ExampleConfig.java
    │   ├── ExampleHandler.java
    │   ├── ExampleCalciteTable.java
    │   └── ExampleCalciteTableFactory.java
    └── resources/META-INF/services/
        └── com.sqlrec.common.schema.ConnectorTableFactory
```

## 发布前检查

- 用合法和缺失的建表参数测试配置校验。
- 测试主键批量查询，包括不存在的 key 和类型转换。
- 测试能下推和不能下推的过滤条件。
- 测试 `INSERT`、`UPDATE`、`DELETE` 后的缓存失效。
- 进行并发查询和客户端断开/恢复测试。
- 确认 SPI 文件已被打包到 JAR，且 Connector 标识符没有与其他实现冲突。

接口和基类可能随项目演进，开发时以 `sqlrec-common` 和内置 Connector 的当前源码为准。
