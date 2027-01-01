# 用 GrowthBook 做 A/B 测试

迭代推荐策略时，怎样验证新策略是否有效？直接比较上线前后的指标，很难排除节假日、促销等因素的影响。通过 A/B 测试，你可以把用户随机分成两组，在同一时期分别使用原策略和新策略，比较两组的点击率、转化率等指标，再决定是否全面上线。

[GrowthBook](https://docs.growthbook.io/overview) 是开源的 A/B 测试平台。你在 GrowthBook 中配置流量比例和实验参数，SQLRec 根据用户 ID 获取分组并执行对应策略。

以新品提权为例，把新品的排序分提高 10%，能否提升首页首位商品的点击率？两组都有一件老商品（90 分）和一件新品（85 分），只有新品的分数乘以动态参数 `new_item_boost`。

| 分组 | `new_item_boost` | 老商品最终分 | 新品最终分 | 排在首位的商品 |
| --- | --- | --- | --- | --- |
| A 组（对照组） | `1.0` | 90 | 85 × 1.0 = 85 | 老商品 `old` |
| B 组（实验组） | `1.1` | 90 | 85 × 1.1 = 93.5 | 新品 `new` |

## 1. 在 GrowthBook 配置分组

1. 创建字符串类型的 [Feature](https://docs.growthbook.io/features/basics)，Key 填 `new_item_boost`，默认值填 `1.0`。
2. 添加 [A/B 实验规则](https://docs.growthbook.io/experiments)，实验 Key 填 `new_item_test`，按用户属性 `id` 分组。让测试环境中的所有用户参与，A、B 组各占 50%，Feature 值分别为 `1.0` 和 `1.1`。
3. 在测试环境启用 Feature、发布规则并启动实验。
4. 在 **SDK Connections** 中创建或选择同一项目和环境的 Java SDK 连接（未开启配置加密），复制 API Host 和 Client Key。

## 2. 用一张 Kafka 表记录多个实验的分组

`ab_tracking` 只保存分组记录，实验参数由 GrowthBook 管理。一次请求命中多个实验时，每个实验记一行，共用同一个 `req_id`。

只验证排序可跳过本节。要保存分组，先创建 Kafka 主题 `ab_tracking`，将 `kafka:9092` 换成 SQLRec 可访问的 Broker 地址，再在 [SQLRec CLI](./clients.md#本地-cli) 中执行以下 SQL。

```sql
CREATE TABLE ab_tracking (
  req_id STRING,
  user_id STRING,
  experiment_id STRING,
  variation_id STRING,
  req_time BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'ab_tracking',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

CREATE OR REPLACE SQL FUNCTION save_ab_tracking;
DEFINE INPUT TABLE request_meta(req_id STRING, user_id STRING, req_time BIGINT);
DEFINE INPUT TABLE tracking(experiment_id STRING, variation_id STRING, user_id STRING);

INSERT INTO ab_tracking
SELECT DISTINCT r.req_id, t.user_id, t.experiment_id, t.variation_id, r.req_time
FROM request_meta r JOIN tracking t ON r.user_id = t.user_id;

RETURN;
```

## 3. 读取动态参数并给新品提权

将 `https://cdn.growthbook.io` 和 `sdk-example` 换成你的 API Host 和 Client Key。示例无需外部商品表。

- [`get_growthbook_features`](../reference/udf/table-functions.md#get-growthbook-features) 命中实验后，将分组记录写入 `tracking`，将提权倍数写入与 Feature Key 同名的变量 `new_item_boost`。
- [`CALL ... ASYNC`](./recommendation-flow.md#异步调用) 在后台将分组记录写入 Kafka。
- `` `get` `` 按浮点数读取提权倍数，未入组时使用 SQL 中的默认值 `1.0`。

```sql
CREATE OR REPLACE SQL FUNCTION ab_rank;
DEFINE INPUT TABLE user_info(id STRING);

-- 声明分组记录的字段
CACHE TABLE tracking_schema AS
SELECT CAST(NULL AS VARCHAR) AS experiment_id,
       CAST(NULL AS VARCHAR) AS variation_id,
       CAST(NULL AS VARCHAR) AS user_id
LIMIT 0;

CACHE TABLE tracking AS
CALL get_growthbook_features(
  'https://cdn.growthbook.io', 'sdk-example', user_info, 'new_item_boost'
) LIKE tracking_schema;

-- 每次请求只生成一个 ID，分组日志和推荐结果共用
CACHE TABLE request_meta AS
SELECT uuid() AS req_id, id AS user_id, CAST(CURRENT_TIMESTAMP AS BIGINT) AS req_time
FROM user_info;

-- 如果跳过了 Kafka 配置，请删去下一行
CALL save_ab_tracking(request_meta, tracking) ASYNC;

-- 排序时只看新品实验，保留未入组的用户
CACHE TABLE settings AS
SELECT r.req_id, r.user_id, t.experiment_id, t.variation_id,
       `get`('new_item_boost', CAST(1.0 AS DOUBLE)) AS boost
FROM request_meta r LEFT JOIN tracking t
  ON r.user_id = t.user_id AND t.experiment_id = 'new_item_test';

CACHE TABLE candidates AS
SELECT 'old' AS item_id, 90 AS base_score, false AS is_new
UNION ALL
SELECT 'new' AS item_id, 85 AS base_score, true AS is_new;

-- 只有新品的分数乘以 boost，返回排名第一的商品
RETURN SELECT req_id, user_id, experiment_id, variation_id, boost, item_id,
              CASE WHEN is_new THEN ROUND(base_score * boost, 2)
                   ELSE base_score END AS score
FROM candidates JOIN settings ON TRUE
ORDER BY score DESC
LIMIT 1;
```

同时参与多个实验时，在 `user_info` 后传入多个 Feature Key。`tracking` 包含所有命中的分组，`settings` 只取新品实验的分组。

## 4. 验证分组和推荐结果

在同一会话中调用函数。用户表必须恰好有一行，列名 `id` 对应 GrowthBook 的分组属性。

```sql
CACHE TABLE test_user AS SELECT '1001' AS id;
CALL ab_rank(test_user);
```

实验配置不变时，同一用户多次调用的分组应相同，`req_id` 应不同。换几个用户 ID，按下表核对结果。

| 情况 | `experiment_id` | `variation_id` | `boost` | `item_id` | `score` |
| --- | --- | --- | --- | --- | --- |
| A 组 | `new_item_test` | `0` | 1.0 | `old` | 90 |
| B 组 | `new_item_test` | `1` | 1.1 | `new` | 93.5 |
| 未入组 | `NULL` | `NULL` | 1.0 | `old` | 90 |

**用 `variation_id` 区分 A 组和未入组用户。** 两者的 `boost` 都是 `1.0`。未入组时，SQLRec 不会将 Feature 默认值写入变量。

只有入组请求会写入 Kafka。异步写入完成后，核对 `ab_tracking` 中的 `req_id` 和分组是否与 SQL 结果一致。

如果所有用户都未入组，检查实验是否已启动、SDK 环境是否正确、用户表列名是否与分组属性一致。

## 5. 在 GrowthBook 中比较两组的点击率

推荐结果返回后，用户未必看到了商品。计算点击率时，以首位商品的实际曝光次数为分母。

### 整理曝光、点击和分组数据

1. 首位商品展示和点击时分别上报事件，带上 `req_id`、`user_id`、`item_id`、事件类型和发生时间。
2. 在数仓中按 `req_id` 和 `item_id` 分别对曝光、点击去重，再将点击匹配到曝光。每次曝光保留一行，有点击记为 `clicked = 1`，否则记为 `0`。
3. 将 Kafka 主题 `ab_tracking` 的消息写入数仓，筛选 `experiment_id = 'new_item_test'`，按 `req_id` 和 `user_id` 关联曝光。只保留已入组的曝光，用曝光时间作为 `timestamp`。

### 连接数仓并配置指标

1. 在 [Data Sources](https://docs.growthbook.io/app/datasources) 中连接数仓，配置实验分组查询（Experiment Assignment Query），返回 `user_id`、`timestamp`、`experiment_id` 和 `variation_id`。
2. 用同一份关联结果创建[事实表（Fact Table）](https://docs.growthbook.io/app/metrics)，保留 `user_id`、`timestamp` 和 `clicked`。创建 Ratio 指标「首位点击率」，分子选 `SUM(clicked)`，分母选 `COUNT(*)`。
3. 在 `new_item_test` 中选择该分组查询，用户标识选 `user_id`，目标指标选「首位点击率」。刷新结果，比较两组点击率。

## 6. 进阶用法

### 动态切换函数

比较召回、排序或打散策略时，可以让 GrowthBook 返回函数名，由 SQLRec [动态切换函数](./recommendation-flow.md#动态选择函数)。下面以规则排序和模型排序为例。

1. 定义规则排序函数 `rank_v1` 和模型排序函数 `rank_v2`。两者都接收 `settings` 和 `candidates`，返回相同的字段和类型，并保留 `req_id`。
2. 在 GrowthBook 创建字符串类型的 Feature `rank_fun`，A、B 组的值分别填 `rank_v1` 和 `rank_v2`。
3. 在 `ab_rank` 中将 `get_growthbook_features` 的最后一个参数改为 `'rank_fun'`，更新 `settings` 中的实验 Key，删去 `boost` 列。将最后的 `RETURN SELECT` 替换为以下语句。

```sql
RETURN CALL GET('rank_fun', 'rank_v1')(settings, candidates)
LIKE FUNCTION 'rank_v1';
```

未入组时默认调用 `rank_v1`。`LIKE FUNCTION 'rank_v1'` 声明两组共用的返回结构。

### 分层实验

消重、召回、排序、打散等环节可以各设一个流量层，复用同一批用户并行开展实验。在 GrowthBook 中，可以为每层创建一个[命名空间（Namespace）](https://docs.growthbook.io/experiments)。

- **同一层内的实验互斥**，统一按 `id` 分流，各自使用互不重叠的流量区间。每个用户在该层最多参与一个实验。
- **不同层独立分流**，各实验用用户 ID 和各自的[随机种子](https://docs.growthbook.io/faq)确定 A/B 分组。同一用户可以同时进入召回实验的 A 组和排序实验的 B 组。

例如，在 `get_growthbook_features` 中同时传入 `'recall_fun'` 和 `'rank_fun'`，SQLRec 就能按各层的分组分别选择召回和排序函数。

### 计算和解读 P 值与置信区间

1. 实验前，在 GrowthBook 的组织或项目设置中选择 [Frequentist（频率学派）统计引擎](https://docs.growthbook.io/statistics/overview)，确定样本量和实验时长。本例采用双侧检验，显著性水平为 `0.05`。
2. 以 A 组为基准，比较「首位点击率」。曝光明细要保留 `user_id`，供 GrowthBook 按用户汇总曝光和点击，[计算 P 值和置信区间](https://docs.growthbook.io/statistics/details)。
3. 达到预定样本量和时长后，在 [Results（结果）](https://docs.growthbook.io/app/experiment-results) 中查看「首位点击率」。固定样本量检验中，不要因 P 值首次低于 `0.05` 就提前结束实验。

以新品提权实验为例，假设 A 组点击率为 8.0%，B 组为 8.4%。

| 指标 | 示例结果 | 如何解读 |
| --- | --- | --- |
| 相对提升 | +5% | 点击率提高 0.4 个百分点，相对提升为 (8.4% − 8.0%) ÷ 8.0% = 5% |
| P 值 | 0.014 | 若两组实际无差异，观察到当前或更极端差异的概率约为 1.4%。P 值低于 0.05，差异显著 |
| 相对提升的 95% 置信区间 | +1% 到 +9% | 区间整体高于 0，支持 B 组有提升，具体幅度仍有不确定性 |

若 P 值大于或等于 `0.05`，证据不足以确认差异，也不能断定两种策略效果相同。
