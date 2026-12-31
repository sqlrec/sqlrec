# 超时、降级与异常恢复

根据业务能否接受备用或部分结果，选择恢复方式：

| 目标 | 方式 | 默认值 |
| --- | --- | --- |
| 主方案失败时使用备用方案 | `IF TIMEIN ... ELSE ...` | 显式编写 |
| 按表减少或关闭文本、向量召回 | `RECALL_RATIO.<表名>` | `1` |
| 多路召回缺一路仍继续合并 | `IGNORE_UNION_EXCEPTION` | `true` |
| 外部 Join 查询失败时继续处理 | `IGNORE_JOIN_QUERY_EXCEPTION` | `true` |
| 分区调用保留成功分区 | `IGNORE_PARTITION_EXCEPTION` | `false` |

忽略开关会改变返回结果的完整性。必需的数据源应关闭对应开关，让错误阻断请求。

## 主方案失败时回退：`IF TIMEIN`

```sql
IF TIMEIN (SELECT 100) THEN (
  CACHE TABLE result_table AS CALL online_rank(items)
) ELSE (
  CACHE TABLE result_table AS SELECT * FROM items
);
```

`100` 是 THEN 分支的时间预算，单位为毫秒：

- 预算内成功时使用 THEN 结果。
- THEN 超时或执行失败时使用 ELSE，包括执行过程中的错误和中断。
- 预算小于等于 0 时，跳过 THEN，直接使用 ELSE。
- 请求已取消或整个 IF 语句已超时时，不再执行 ELSE。

两个分支必须都写入同名、结构兼容的缓存表，或都使用 `RETURN`。超时或失败的 THEN 结果不会覆盖备用结果。分支语法见 [IF 参考](../reference/sql.md#if)。

动态预算可从请求变量读取：

```sql
IF TIMEIN (SELECT CAST(`get`('rank_timeout_ms', '80') AS BIGINT)) THEN (
  CACHE TABLE result_table AS CALL online_rank(items)
) ELSE (
  CACHE TABLE result_table AS SELECT * FROM items
);
```

普通 `IF` 只选择条件分支，THEN 失败不会自动执行 ELSE。`TIMEIN <= 0` 表示直接降级；`NODE_EXEC_TIMEOUT <= 0` 则表示不设置节点超时。

## 按表调整召回条数

通过 SQL `SET` 或 [API 的 `params`](./api.md#传递执行参数) 设置召回保留比例。默认库使用表名，其他库使用 `库名.表名`，均使用原表名。

```sql
SET 'RECALL_RATIO.item_text' = '0.5';
SET 'RECALL_RATIO.shop.item_vector' = '0';
```

如果文本检索原本是 `LIMIT 101`，上例会让每条输入最多召回 50 条。向量检索直接返回空结果，不向 `shop.item_vector` 发起检索请求。主键查询、扫描和写入不受影响。

取值范围为 `[0, 1]`。比例为正时，召回上限按原始 `LIMIT` 乘以比例后向下取整，最小为 1。设为 `1` 或不传该变量即可使用原始 `LIMIT`。

每个 Join 在开始执行时读取一次配置，不读取环境变量。格式错误、超出范围或传入 `NaN`、无穷大时，系统记录一条 WARN 日志，按原始 `LIMIT` 继续检索。

## 多路召回继续合并：`IGNORE_UNION_EXCEPTION`

```sql
SET 'IGNORE_UNION_EXCEPTION' = 'true';

CACHE TABLE recall_a AS CALL itemcf_recall(user_info);
CACHE TABLE recall_b AS CALL hot_recall(user_info);
CACHE TABLE all_recall AS
SELECT * FROM recall_a
UNION ALL
SELECT * FROM recall_b;
```

上例中，如果 `recall_a` 失败，仍会返回 `recall_b` 的结果。依赖失败结果的后续缓存语句会被跳过。正常返回空表不会触发跳过。

仅用于简单 UNION 合并或静态调用 `weighted_merge` 的缓存结果支持自动降级，包括函数调用、同名表覆盖和 `IF` 写入的结果。`IF TIMEIN` 的主分支失败时，先尝试 ELSE，备用分支也失败时才按空表处理。

**不支持自动降级的情况**

- 合并之外还需要使用该结果，例如直接返回结果、判断 IF 条件或计算 TIMEIN 时长。
- 同一条 UNION 语句中任一分支包含 JOIN、聚合等复杂计算。如需降级，可先用 `CACHE TABLE` 完成复杂计算，再用 UNION 合并。
- 同一张表多次写入，且包含 INSERT 等追加写入。
- 请求已取消。

必需的召回源可设置 `SET 'IGNORE_UNION_EXCEPTION' = 'false';`，或通过 `IF TIMEIN` 明确编写备用方案。

## Join 查询失败继续处理：`IGNORE_JOIN_QUERY_EXCEPTION`

```sql
SET 'IGNORE_JOIN_QUERY_EXCEPTION' = 'true';

CACHE TABLE enriched AS
SELECT u.user_id, i.item_id, i.category
FROM users u
LEFT JOIN item_features i ON u.item_id = i.item_id;
```

| 查询类型 | 失败后的结果 |
| --- | --- |
| KV 主键 Join | 使用本次查询键的未过期本地缓存；缺少缓存的键按无匹配处理，不逐键重试后端 |
| KV 非主键 Join | 跳过失败的 key，继续其他查询 |
| Vector Join | 失败的左侧行没有匹配结果，其他行继续 |

LEFT JOIN 无匹配时保留左行、右侧补 NULL；INNER JOIN 不返回该匹配。需要严格失败时，设置 `IGNORE_JOIN_QUERY_EXCEPTION=false`。

该开关只处理外部查询失败，不处理 SQL、表结构或输入错误。KV Join 的取消、中断和执行超时仍向上传播。

## 分区调用保留成功结果：`IGNORE_PARTITION_EXCEPTION`

```sql
SET 'IGNORE_PARTITION_EXCEPTION' = 'true';

CACHE TABLE ranked AS
CALL rank_partition(items)
PARTITION BY items SIZE GET('partition_size', 100);
```

默认情况下，任一分区失败都会使整个调用失败。开启后，部分分区失败或超时时，调用可能只返回成功分区的结果。所有分区都失败时，调用仍会报错。仅在业务允许返回部分结果时开启此选项。

空输入返回空结果。需要同步判断成功与否时不要使用 `ASYNC`；分区大小和调用规则见 [CALL](../reference/sql.md#call)。

## 配置与排障

`IGNORE_*` 开关的取值优先级为“本次执行参数 > 同名环境变量 > 默认值”。SQL `SET` 和 API 的 `params` 可设置本次执行参数。

`NODE_EXEC_TIMEOUT` 为节点执行预算，单位为毫秒，默认 `0`（不限制）。整个 IF 共用这一预算，条件、THEN、ELSE 不会分别重置计时。

编译期的表、函数、字段或类型错误应先修正 SQL。运行期是否恢复取决于所在分支；请求取消始终终止执行。需要结果顺序时，在合并后显式使用 `ORDER BY`。

通过[可观测性](../operations/observability.md#常用指标)查看节点失败、合并降级和 TIMEIN 分支指标，确认部分结果是否符合预期。
