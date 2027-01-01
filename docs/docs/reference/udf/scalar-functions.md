# 标量函数

标量函数在 `SELECT`、`WHERE`、`ORDER BY` 等表达式中使用，对每行输入返回一个值。SQLRec 同时提供 Calcite 标准函数和面向推荐场景的内置标量函数。

在 Flink SQL 或 Spark SQL 中使用 SQLRec 函数时，可直接查看[注册类名](#sqlrec-内置标量函数)和[注册示例](./index.md#registration)。

## Calcite 内置函数

除 SQLRec 自身提供的 UDF 外，普通 `SELECT` 查询还可以直接使用 SQLRec 所依赖的 Apache Calcite 1.32.0 标准内置函数，无需通过 `CREATE FUNCTION` 注册。

```sql
SELECT ABS(-10), POWER(2, 3), UPPER('sqlrec');

SELECT category,
       COUNT(*) AS item_count,
       ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC) AS row_num
FROM candidates
GROUP BY category, score;

SELECT JSON_VALUE('{"item_id": 1001}', 'strict $.item_id');
```

SQLRec 当前已经验证支持的主要函数如下。表格中的函数名是代表性清单，同一函数支持的参数类型和具体语法请参考 Calcite SQL 文档。

| 分类 | 函数 |
|------|------|
| 数值函数 | `ABS`、`ACOS`、`ASIN`、`ATAN`、`ATAN2`、`CBRT`、`CEIL`、`COS`、`COT`、`DEGREES`、`EXP`、`FLOOR`、`LN`、`LOG10`、`MOD`、`PI`、`POWER`、`RADIANS`、`RAND`、`RAND_INTEGER`、`ROUND`、`SIGN`、`SIN`、`SQRT`、`TAN`、`TRUNCATE` |
| 字符串函数 | `ASCII`、`CHAR_LENGTH`、`CHARACTER_LENGTH`、`UPPER`、`LOWER`、`INITCAP`、`POSITION`、`OVERLAY`、`REPLACE`、`SUBSTRING`、`TRIM`，以及字符串连接运算符 `\|\|` |
| 空值和类型转换 | `COALESCE`、`NULLIF`、`CAST`、`CASE` |
| 日期时间函数 | `CURRENT_DATE`、`CURRENT_TIME`、`CURRENT_TIMESTAMP`、`EXTRACT`、`YEAR`、`QUARTER`、`MONTH`、`WEEK`、`DAYOFYEAR`、`DAYOFMONTH`、`DAYOFWEEK`、`HOUR`、`MINUTE`、`SECOND`、`LAST_DAY`、`TIMESTAMPADD`、`TIMESTAMPDIFF` |
| 集合函数 | `ARRAY`、`MAP`、`MULTISET` 构造器，集合下标访问，以及 `CARDINALITY`、`ELEMENT` |
| 聚合函数 | `COUNT`、`SUM`、`AVG`、`MIN`、`MAX`、`EVERY`、`SOME`、`ANY_VALUE`、`SINGLE_VALUE`、`MODE`、`APPROX_COUNT_DISTINCT`、`BIT_AND`、`BIT_OR`、`BIT_XOR`、`COLLECT`、`LISTAGG`、`FUSION`、`INTERSECTION` |
| 统计聚合函数 | `STDDEV`、`STDDEV_POP`、`STDDEV_SAMP`、`VARIANCE`、`VAR_POP`、`VAR_SAMP`、`COVAR_POP`、`COVAR_SAMP`、`REGR_COUNT`、`REGR_SXX`、`REGR_SYY` |
| 分组和窗口函数 | `GROUPING`、`GROUPING_ID`、`GROUP_ID`、`ROW_NUMBER`、`RANK`、`DENSE_RANK`、`NTILE`、`FIRST_VALUE`、`LAST_VALUE`、`NTH_VALUE`、`LEAD`、`LAG` |
| JSON 函数 | `JSON_EXISTS`、`JSON_VALUE`、`JSON_QUERY`、`JSON_OBJECT`、`JSON_ARRAY`、`JSON_OBJECTAGG`、`JSON_ARRAYAGG`、`JSON_TYPE`、`JSON_DEPTH`、`JSON_LENGTH`、`JSON_KEYS`、`JSON_PRETTY`、`JSON_REMOVE`、`JSON_STORAGE_SIZE` |

使用时请注意以下限制：

- `PI` 是无参数函数，语法为 `SELECT PI`，而不是 `PI()`。
- SQLRec 当前只接入 Calcite 标准函数表，没有接入 MySQL、PostgreSQL、Oracle、Spark 或 BigQuery 等 `SqlLibrary` 方言扩展。使用 MySQL 风格词法解析并不表示 `IFNULL`、`DATE_FORMAT`、`NVL` 等方言函数自动可用。
- `CUME_DIST`、`PERCENT_RANK`、`PERCENTILE_CONT` 和 `PERCENTILE_DISC` 当前无法生成可执行的 Enumerable 计划。
- `LOCALTIME`、`LOCALTIMESTAMP`、`USER`、`CURRENT_USER`、`SESSION_USER`、`SYSTEM_USER` 和 `CURRENT_SCHEMA` 依赖的运行上下文尚未完整提供。
- SQLRec 列不支持 `BINARY`、`VARBINARY` 及其别名 `BYTES`，数组和 MAP 的嵌套列类型同样适用。
- `TUMBLE`、`HOP`、`SESSION` 以及 `MATCH_RECOGNIZE` 专用函数不属于普通标量 UDF，目前没有 SQLRec 端到端支持保证。

相关参考：

- [Apache Calcite SQL 语言和内置函数参考](https://calcite.apache.org/docs/reference.html)

Calcite 官方参考页可能对应比 SQLRec 依赖更新的版本，并且包含方言扩展。判断函数是否可用于 SQLRec 时，应以上述已验证清单和项目实际依赖版本为准。

## SQLRec 内置标量函数

在 Flink SQL 和 Spark SQL 中注册时，给下表的类名加上包名前缀 `com.sqlrec.udf.scalar.`，具体步骤见[注册示例](./index.md#registration)。“—”表示该实现仅供 SQLRec 使用。`ip` 与 `inner_product` 共用 `IpFunction`，如需同时使用这两个名称，请分别注册。

| 用途 | 函数 | Flink / Spark 注册类名 |
| --- | --- | --- |
| 数组判断 | [`array_contains`](#array-contains)、[`array_contains_all`](#array-contains-all)、[`array_contains_any`](#array-contains-any) | — |
| 随机向量 | [`random_vec`](#random-vec) | `RandomVecFunction` |
| 向量归一化 | [`l2_norm`](#l2-norm) | `L2NormFunction` |
| 内积 | [`ip`](#ip)、[`inner_product`](#vector-search) | `IpFunction` |
| 余弦相似度 | [`cosine`](#vector-search) | `CosineFunction` |
| 平方 L2 距离 | [`l2`](#vector-search) | `L2Function` |
| 文本检索 | [`text_match`](#text-search)、[`text_match_all`](#text-search)、[`text_match_phrase`](#text-search)、[`text_score`](#text-search) | — |
| 请求标识 | [`uuid`](#uuid) | `UuidFunction` |
| 执行变量 | [`get`](#get) | — |
| HTTP 请求 | [`http_post`](#http-post) | `HttpPostFunction` |
| 文本向量 | [`llm_embed_text`](#远程模型函数) | `LlmEmbedTextFunction` |
| 文本生成 | [`llm_complete`](#远程模型函数) | `LlmCompleteFunction` |
| 图片向量 | [`ark_embed_image`](#远程模型函数) | `ArkEmbedImageFunction` |

数组包含函数按数值比较不同数字类型，例如 `INT` 的 1 与 `BIGINT` 的 1 相等，比较时保留大整数精度；字符串不会自动转换为数字。

### array_contains

数组包含函数，检查数组是否包含指定元素。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `list` | ARRAY | 输入数组 |
| `element` | ANY | 要检查的元素 |

**返回值**：如果数组包含该元素返回 `true`，否则返回 `false`；如果任一参数为 `null` 则返回 `null`。

**使用示例**：

```sql
-- 检查用户标签是否包含 'vip'
SELECT
    user_id,
    array_contains(tags, 'vip') AS is_vip
FROM user_info;

-- 筛选包含特定标签的用户
SELECT *
FROM user_info
WHERE array_contains(tags, 'active') = true;
```

---

### array_contains_all

数组全包含函数，检查数组是否包含所有指定元素。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `list` | ARRAY | 输入数组 |
| `elements` | ARRAY | 要检查的元素列表 |

**返回值**：如果数组包含所有指定元素返回 `true`，否则返回 `false`；如果任一参数为 `null` 则返回 `null`。

**使用示例**：

```sql
-- 检查用户是否同时拥有多个标签
SELECT
    user_id,
    array_contains_all(tags, ARRAY['vip', 'active']) AS is_vip_active
FROM user_info;

-- 筛选同时满足多个条件的用户
SELECT *
FROM user_info
WHERE array_contains_all(tags, ARRAY['premium', 'verified']) = true;
```

---

### array_contains_any

数组任一包含函数，检查数组是否包含指定元素中的任意一个。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `list` | ARRAY | 输入数组 |
| `elements` | ARRAY | 要检查的元素列表 |

**返回值**：如果数组包含任一指定元素返回 `true`，否则返回 `false`；如果任一参数为 `null` 则返回 `null`。

**使用示例**：

```sql
-- 检查用户是否拥有任意一个 VIP 等级
SELECT
    user_id,
    array_contains_any(levels, ARRAY['gold', 'platinum', 'diamond']) AS is_high_level
FROM user_info;

-- 筛选拥有任意指定标签的用户
SELECT *
FROM user_info
WHERE array_contains_any(tags, ARRAY['new_user', 'trial']) = true;
```

---

### random_vec

随机向量生成函数，生成指定维度的归一化随机向量。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `dimension` | INT | 向量维度，必须是正整数 |

**返回值**：返回归一化的随机向量（`ARRAY<DOUBLE>`），向量的 L2 范数为 1。

**使用示例**：

```sql
-- 生成 64 维随机向量
SELECT
    user_id,
    random_vec(64) AS random_embedding
FROM user_info;

-- 为冷启动用户生成随机向量
CACHE TABLE cold_start_users AS
SELECT
    user_id,
    random_vec(128) AS user_embedding
FROM new_users;

-- 从执行变量读取维度，缺省使用 128
SELECT random_vec(`get`('embedding_dim', 128));
```

**注意事项**：
- 维度必须是正整数
- 生成的向量已归一化，可直接用于相似度计算

---

### uuid

UUID 生成函数，生成一个随机的 UUID 字符串。

**返回值**：返回一个随机 UUID 字符串，格式如 `ee073e63-b74a-4c7e-8fea-60459729099c`。

**使用示例**：

```sql
-- 生成请求 ID
CACHE TABLE request_meta AS
SELECT
    user_id,
    CAST(CURRENT_TIMESTAMP AS BIGINT) AS req_time,
    uuid() AS req_id
FROM user_info;
```

---

### l2_norm

L2 归一化函数，对向量进行 L2 归一化处理。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `vector` | ARRAY | 输入向量，必须是数字列表 |

**返回值**：返回归一化后的向量（`ARRAY<DOUBLE>`），使得向量的 L2 范数为 1。

**使用示例**：

```sql
-- 对用户向量进行归一化
CACHE TABLE normalized_user AS
SELECT
    user_id,
    l2_norm(user_embedding) AS normalized_embedding
FROM user_features;
```

---

### ip

内积（Inner Product）计算函数，计算两个向量的内积（点积）。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `emb1` | ARRAY | 第一个向量，必须是数字列表 |
| `emb2` | ARRAY | 第二个向量，必须是数字列表 |

**返回值**：返回两个向量的内积（`DOUBLE`）。

**使用示例**：

```sql
-- 计算用户向量和物品向量的内积
SELECT
    user_id,
    item_id,
    ip(user_embedding, item_embedding) AS similarity
FROM user_item_pairs;
```

### 向量检索函数 {#vector-search}

`cosine(emb1, emb2)` 返回余弦相似度，`l2(emb1, emb2)` 返回平方 L2 距离。两者都接收两个数值数组并返回 `DOUBLE`。

用 `JOIN ... ON TRUE` 关联请求表和 Milvus 表。每条请求独立取 Top K。`ORDER BY` 必须只有一个向量评分表达式，显式度量须与向量索引匹配。用正整数常量指定 `LIMIT K` 或 `FETCH FIRST K ROWS ONLY`，并省略 `OFFSET` 或使用 `OFFSET 0`。完整写法见[检索示例](../../guides/recommendation-flow.md#retrieval)。

升级已有 SQL 时，为依赖旧配置 `DEFAULT_VECTOR_SEARCH_LIMIT` 的向量检索显式补上 `LIMIT`。省略限制会导致查询规划失败。

| 排序表达式 | 度量 | 顶层 AND 中可用的分数条件 |
| --- | --- | --- |
| `inner_product(q.vec, d.vec) DESC` | IP，普通计算与 `ip` 相同 | `inner_product(q.vec, d.vec) >= q.min_score` |
| `cosine(q.vec, d.vec) DESC` | COSINE | `cosine(q.vec, d.vec) >= 0.8` |
| `l2(q.vec, d.vec) ASC` | L2 | `l2(q.vec, d.vec) <= 5` |
| `ip(q.vec, d.vec)` | 沿用索引度量，兼容已有 SQL，排序方向由索引决定 | 不支持，请改用显式度量 |

分数条件须与排序使用相同的函数和参数。阈值可以是数值常量或请求表数值列。低于相似度下限或高于距离上限的结果会被剔除。阈值为 `NULL` 时，该请求没有结果。

候选过滤在 Milvus 取 Top K 前执行。支持比较、`IN`、`NOT IN`、`BETWEEN`、`LIKE`、布尔列、`IS NULL`、`IS NOT NULL` 和数组包含。使用 `array_contains(q.ids, d.id)` 限定候选，前面加 `NOT` 排除候选。ID 支持整数或字符串。

---

### 文本和向量检索的请求参数

SQLRec 按请求行计算只依赖左表的确定性表达式，再将筛选条件下推到连接器。例如，分类编号为 0 时跳过分类过滤，预算为空时跳过价格过滤。

```sql
WHERE (q.category_id = 0 OR d.category_id = q.category_id)
  AND (q.budget IS NULL OR d.price <= q.budget + q.coupon)
  AND d.published >= q.now_ms - q.days * 86400000
```

特殊值由 SQL 显式指定。例如，下面把空数组和 `NULL` 都视为“全部 ID”。去掉 `q.ids IS NULL OR` 后，空数组仍表示全部 ID，`NULL` 则不会命中任何 ID。

```sql
AND (q.ids IS NULL OR CARDINALITY(q.ids) = 0 OR array_contains(q.ids, d.id))
```

右表字段的运算须由连接器支持。分数阈值可用的写法见各检索函数。

### 文本检索函数 {#text-search}

这四个函数用于 [OpenSearch 表](../connectors/builtin-connectors.md#opensearch)的文本检索 Join。第一个参数可以是字符串常量、左表字符串列或请求侧字符串表达式，如 `LOWER(TRIM(q.words))`。后面至少指定一个右表字符串列。

| 调用 | 返回类型 | 含义 |
| --- | --- | --- |
| `text_match(query, field, ...)` | BOOLEAN | 任一字段命中任一词 |
| `text_match_all(query, field, ...)` | BOOLEAN | 至少一个字段命中全部词 |
| `text_match_phrase(query, field, ...)` | BOOLEAN | 至少一个字段按顺序命中连续短语 |
| `text_score(query, field, ...)` | DOUBLE | 指定字段的匹配分数，多字段取最高分 |

下面使用连接器示例中的 `articles` 表，按标题和正文的最佳匹配分数排序。同分时优先返回最新文章。

```sql
CACHE TABLE requests AS
SELECT 1 AS rid, 'red fox' AS words, 'en' AS lang;

SELECT q.rid, d.id, d.title,
       text_score(q.words, d.title) AS title_score,
       text_score(q.words, d.body) AS body_score,
       text_score(q.words, d.title, d.body) AS relevance
FROM requests q JOIN articles d ON TRUE
WHERE text_match(q.words, d.title, d.body)
  AND d.lang = q.lang
ORDER BY relevance DESC, d.published DESC, d.id ASC
LIMIT 3;
```

只命中正文时，`title_score` 为 0，`relevance` 等于 `body_score`。一次返回多个不同分数需要 OpenSearch 支持 `include_named_queries_score=true`。

- 使用文本匹配时，在 `WHERE` 中匹配，每条 `OR` 路径至少包含一个正向匹配条件。空白或 `NULL` 搜索词不会命中。可叠加范围、`IN`、`LIKE` 和数组包含等过滤条件。
- `text_score` 沿用相同搜索词和字段对应的匹配模式。字段未参与正向匹配或匹配模式有歧义时，规划会报错。
- 最低分可写成顶层条件 `AND text_score(q.words, d.title, d.body) >= 1.5`。阈值也可以用请求表数值列，如 `q.min_score`。阈值须非负，NULL 会跳过该请求。若同时按分数排序，两处必须使用同一个评分表达式。
- `ORDER BY` 可以按文档字段、一个 `text_score` 表达式或两者组合排序。每条请求独立取 Top K，用正整数常量指定 `LIMIT K` 或 `FETCH FIRST K ROWS ONLY`，并省略 `OFFSET` 或使用 `OFFSET 0`。

也可以保留 `JOIN ... ON TRUE`、文档字段排序和条数限制，省略文本匹配与评分函数。见[按发布时间取最新文章](../../guides/recommendation-flow.md#retrieval)。

---

### get

变量获取函数，从执行上下文中获取变量的值。常用于在SQL中引用通过 `SET` 语句设置的变量。

**参数**：

| 参数 | 类型 | 说明 |
|------|------|------|
| `key` | VARCHAR | 变量名 |
| `defaultValue` | VARCHAR / INT / BIGINT / DOUBLE / BOOLEAN | 可选，变量不存在时返回的默认值，也决定返回类型 |

变量存在时，`get` 返回 `VARCHAR`，若提供了默认值，则将变量字符串转换为默认值对应的类型。变量不存在时返回 `defaultValue`，未指定默认值时返回 `NULL`。空字符串视为已设置的值。

变量存在但无法转换为目标类型时直接报错，不使用默认值；整数溢出同样报错。布尔值只接受不区分大小写的 `true` 和 `false`。浮点数默认值请显式转换类型，例如 `CAST(0.5 AS DOUBLE)`。

::: warning 注意
由于 `get` 是 SQL 关键字，使用时需要用反引号包裹函数名，写作 `` `get` ``。
:::

**使用示例**：

```sql
-- 设置变量
SET 'user_id' = '12345';

-- 获取变量值
SELECT `get`('user_id') AS user_id;

-- 在表达式中使用
SELECT `get`('user_id') || '_suffix' AS user_id_with_suffix;

-- 默认值决定返回类型
SELECT `get`('limit_count', 50) AS limit_count; -- INT
SELECT `get`('timeout', CAST(1000 AS BIGINT)) AS timeout; -- BIGINT
SELECT `get`('weight', CAST(0.5 AS DOUBLE)) AS weight; -- DOUBLE
SELECT `get`('enabled', false) AS enabled; -- BOOLEAN
SELECT `get`('name', 'anonymous') AS name; -- VARCHAR

-- 类型转换
SELECT CAST(`get`('limit_count') AS INT) AS limit_count;

-- 从表中获取变量名并使用
CACHE TABLE var_names AS SELECT 'user_id' AS var_name;
SELECT `get`(var_name) AS var_value FROM var_names;
```

**典型应用场景**：
- 参数化SQL查询
- 动态配置传递
- 跨语句共享变量

动态选择被调函数时使用 `GET('callee', 'fallback')`，写法见[推荐流程指南](../../guides/recommendation-flow.md#动态选择函数)。

### http_post {#http-post}

`http_post(url, body [, headers])` 同步发送 HTTP POST 请求。参数和返回值均为字符串。函数按 UTF-8 发送请求体，返回响应正文。

```sql
SELECT http_post(
    'http://sqlrec:30001/api/v1/demo_rec',
    '{"data":{"user_info":[{"user_id":1000001}]}}'
);

SELECT http_post(url, payload, '{"Content-Type":"text/plain","X-Source":"batch"}')
FROM requests;
```

- 默认 `Content-Type` 为 `application/json`。可用键和值均为字符串的 JSON 对象设置或覆盖请求头。省略 `headers` 或传入 SQL `NULL` 时使用默认值。
- `url` 或 `body` 为 `NULL` 时返回 `NULL`，不发送请求。网络错误、超时或非 2xx 响应会抛出异常。函数不跟随重定向，单次调用总超时为 30 秒。
- 每次求值都会发起请求，任务重试可能导致重复调用。请使用可信地址，避免将密钥直接写入 SQL。

在 Spark SQL 和 Flink SQL 中，按[注册示例](./index.md#registration)注册 `com.sqlrec.udf.scalar.HttpPostFunction`。

### 远程模型函数

三个函数均接收四个必填的 `VARCHAR` 参数，最后的 `options_json` 可省略并使用默认配置：

| 函数 | 签名 | 返回类型 |
|------|------|----------|
| `llm_embed_text` | `(endpoint, api_key, model, text [, options_json])` | `ARRAY<DOUBLE>` |
| `llm_complete` | `(endpoint, api_key, model, prompt [, options_json])` | `VARCHAR` |
| `ark_embed_image` | `(endpoint, api_key, model, image [, options_json])` | `ARRAY<DOUBLE>` |

`endpoint` 是完整 HTTP(S) 接口地址，不自动拼接路径。`model` 原样传给服务端。非空 `api_key` 通过 `Authorization: Bearer ...` 发送；空字符串用于无需鉴权的兼容服务。建议由执行上下文注入密钥并使用 `` `get`('llm_api_key') `` 读取，避免 SQL 字面量进入 SQL 日志、计划或元数据；UDF 自身的异常不包含密钥、输入和响应正文。

```sql
-- OpenAI 文本向量协议
SELECT llm_embed_text(
    'https://api.openai.com/v1/embeddings',
    `get`('llm_api_key'),
    'text-embedding-3-small',
    title,
    '{"request":{"dimensions":1024},"runtime":{"timeout_ms":10000}}'
) AS embedding
FROM items;

-- OpenAI Chat Completions 协议，prompt 包装为一条 user 消息
SELECT llm_complete(
    'https://api.openai.com/v1/chat/completions',
    `get`('llm_api_key'),
    `get`('llm_model'),
    CONCAT('请总结：', content),
    '{"request":{"max_completion_tokens":128}}'
) AS summary
FROM articles;

-- 方舟多模态协议：单张图片，支持图片 URL 或 data:image/...;base64,...
SELECT ark_embed_image(
    'https://ark.cn-beijing.volces.com/api/v3/embeddings/multimodal',
    `get`('ark_api_key'),
    'doubao-embedding-vision-251215',
    image_url,
    '{"request":{"dimensions":1024},"runtime":{"timeout_ms":10000}}'
) AS embedding
FROM items;
```

省略 `options_json`、传入 `'{}'` 或 SQL `NULL` 都会使用默认配置。如需配置，可在 JSON 对象中设置以下两项。

| 配置项 | 说明 |
| --- | --- |
| `request` | 模型参数直接写入 HTTP 请求体，例如 `dimensions`、`temperature`、`max_completion_tokens`。请按远端服务的要求填写参数和取值。 |
| `runtime` | 仅在本地读取 `timeout_ms`，取值为 1 到 300000 的整数，默认 30000。超时包含等待并发名额和接收完整响应的时间。 |

其他顶层字段和 `runtime` 字段会被忽略。`model` 由 SQL 参数指定。向量函数设置 `input` 和 `encoding_format`，文本生成函数设置 `messages`、`stream`、`n` 和 `store`。这些值会覆盖 `request` 中的同名字段。`request` 的内容会发给远端服务，请勿在其中填写密钥。

配置结构错误、超时参数无效、远端 HTTP 失败、超时、响应格式错误和执行中断均抛出异常。输入内容为 SQL `NULL` 时直接返回 `NULL`，不校验其他参数，也不发送请求。空文本 embedding 报错。

向量以 `float` 编码请求，转换为 Java `List<Double>`，校验向量非空且每个元素都是有限数值。返回维度以服务实际输出为准，不额外归一化。OpenAI 读取 `data[0].embedding`，方舟读取 `data.embedding`。图片地址或 Base64 内容由服务端校验。方舟图片函数仅暴露单图稠密向量，不支持视频、混合内容、稀疏或多向量输出；不能用 OpenAI 文本 embedding 与另一个模型的图片向量直接做跨模态检索。

文本生成固定 `stream=false`、`n=1`、`store=false`，读取 `choices[0].message.content`。拒绝、内容过滤和缺少文本按远端错误处理；因长度上限截断时返回已有文本。首版不支持 Responses API、工具调用或会话历史。

自托管 `huggingface.transformers` 服务默认提供 `/v1/chat/completions` 和 `/v1/embeddings`，可直接作为前两个函数的 endpoint；`model` 使用该服务的别名，默认等于 SQL Model 名。无需修改 UDF 或开启服务参数。聊天模型需要自带 chat template，embedding 保持原始维度。配置和 SQL 示例见 [Hugging Face OpenAI 接口](../models/huggingface.md#openai-兼容接口)。

远程调用按行同步执行，不自动重试或缓存结果。每个客户端最多有 32 个在途请求，连接超时为 2 秒；运行时超时也包含等待并发名额的时间。查询重跑或任务恢复可能重复调用远端。

部署前请查看[JAR 加载和 Spark SQL 注册示例](./index.md#registration)。在 Flink SQL 中可以执行以下语句注册这三个函数。

```sql
CREATE FUNCTION llm_embed_text AS 'com.sqlrec.udf.scalar.LlmEmbedTextFunction';
CREATE FUNCTION llm_complete AS 'com.sqlrec.udf.scalar.LlmCompleteFunction';
CREATE FUNCTION ark_embed_image AS 'com.sqlrec.udf.scalar.ArkEmbedImageFunction';
```

协议参考：[OpenAI Embeddings](https://developers.openai.com/api/reference/resources/embeddings/methods/create)、[OpenAI Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create)、[方舟多模态向量化](https://console.volcengine.com/ark/region:cn-beijing/docs/multimodal-vectorization-api)。
