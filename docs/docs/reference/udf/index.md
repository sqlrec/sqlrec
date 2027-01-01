# UDF 基础概念

UDF（用户定义函数）用于补充 SQL 表达式和 SQLRec 表处理能力。内置函数开箱即用；当内置能力不能满足业务需求时，也可以用 Java 扩展自定义 UDF。

## 函数类型

| 类型 | 适合解决的问题 | 调用方式 | 结果 |
|------|----------------|----------|------|
| 标量函数 | 对单个值做判断、转换或计算 | 在 `SELECT`、`WHERE`、`ORDER BY` 等表达式中调用 | 每行返回一个值 |
| 表函数 | 对整张表去重、打散、合并或调用外部服务 | 使用 `CALL` 调用 | 返回一张 `CacheTable`，或只产生副作用 |

例如，`array_contains` 是标量函数，`dedup` 是表函数：

```sql
SELECT user_id
FROM user_info
WHERE array_contains(tags, 'vip') = true;

CACHE TABLE dedup_recall AS
CALL dedup(recall_item, exposed_item, 'item_id', 'item_id');
```

普通 SQL 表达式还可以直接使用 Calcite 内置函数，例如 `ABS`、`UPPER`、`COUNT` 和 `ROW_NUMBER`。这些函数不需要注册，完整清单及兼容性说明见[标量函数](./scalar-functions.md#calcite-内置函数)。

## 引擎兼容性 {#engine-support}

SQLRec 会自动注册内置 UDF。在 Flink SQL 和 Spark SQL 中，部分标量函数可以通过 Hive UDF 接口注册。下表只列出 SQLRec 提供的实现，其他引擎可能自带同名函数，例如 `array_contains` 和 `uuid`。

| 函数 | SQLRec | Flink SQL | Spark SQL |
| --- | --- | --- | --- |
| `ip`、`inner_product`、`cosine`、`l2`、`l2_norm`、`random_vec`、`uuid` | 内置 | Hive UDF | Hive UDF |
| [`http_post`](./scalar-functions.md#http-post) | 内置 | Hive UDF | Hive UDF |
| [`llm_embed_text`、`llm_complete`、`ark_embed_image`](./scalar-functions.md#远程模型函数) | 内置 | Hive UDF | Hive UDF |
| `array_contains`、`array_contains_all`、`array_contains_any`、`get` | 内置 | — | — |
| [`text_match`、`text_match_all`、`text_match_phrase`、`text_score`](./scalar-functions.md#text-search) | 仅限文本检索 | — | — |
| [通过 `CALL` 调用的表函数](./table-functions.md#函数列表) | 内置 | — | — |
| [`batch_call_service`](./table-functions.md#batch-call-service) | — | `LATERAL TABLE` | — |

“—”表示项目未提供可在该引擎直接注册的实现。在 Flink 和 Spark 中，`ip`、`inner_product`、`cosine` 和 `l2` 逐行计算分数。[Milvus Top K 检索](./scalar-functions.md#vector-search)依赖 SQLRec 的查询规划器。

### 注册标量函数 {#registration}

下面将 `IpFunction` 注册为 `sqlrec_ip`，避免与已有函数重名。两条查询都返回 `32.0`。其他函数的注册类名见[标量函数列表](./scalar-functions.md#sqlrec-内置标量函数)。

在 **Flink SQL** 中，为作业部署包含依赖的 `sqlrec-flink-<version>.jar`，切换到 `HiveCatalog` 并加载 `HiveModule`。

```sql
CREATE FUNCTION sqlrec_ip AS 'com.sqlrec.udf.scalar.IpFunction';
SELECT sqlrec_ip(ARRAY[1, 2, 3], ARRAY[4, 5, 6]);
```

在 **Spark SQL** 中启用 Hive 支持，通过 `--jars` 将同一个 `sqlrec-flink-<version>.jar` 加载到 Driver 和 Executor。该包已包含远程模型函数的依赖。下面注册的[临时 Hive UDF](https://spark.apache.org/docs/3.5.6/sql-ref-functions-udf-hive.html) 仅在当前会话有效。

```sql
CREATE TEMPORARY FUNCTION sqlrec_ip AS 'com.sqlrec.udf.scalar.IpFunction';
SELECT sqlrec_ip(array(1, 2, 3), array(4, 5, 6));
```

## 参数与返回结果

- 表函数中的表参数直接传缓存表名，字符串参数使用单引号，例如 `'item_id'`。
- 标量函数遵循 SQL 表达式的类型规则；遇到 `NULL` 时，以各函数的返回值说明为准。
- 返回表的字段通常继承输入表，或在输入字段后追加新字段。具体结构以各函数的“返回值”说明为准。
- `ExecuteContext`、`ReadonlyContext` 和 `DataContext` 等运行上下文由 SQLRec 自动提供，不需要在 SQL 中传入。

## 如何选择

- 需要在表达式里逐行计算：查看[标量函数](./scalar-functions.md)。
- 需要处理或生成整张缓存表：查看[表函数](./table-functions.md)。
- 内置函数无法满足需求：查看[自定义 UDF](../../development/custom-udf.md)。

::: tip UDF 与 SQL 函数
Java UDF 适合复用 Java 代码或接入外部能力；由多条 SQL 组合而成的业务流程，通常更适合使用 [SQL 函数](../../guides/recommendation-flow.md#完整示例)。
:::
