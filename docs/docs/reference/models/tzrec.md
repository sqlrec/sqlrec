# 推荐模型（TZRec）

| 推荐任务 | 模型 | 输出 |
| --- | --- | --- |
| 按点击概率排序 | [Wide & Deep](#wide-deep-模型)、[DeepFM](#deepfm-模型) | `probs` |
| 召回相似物品 | [DSSM](#dssm-模型) | 用户向量和物品向量 |
| 同时预测点击、点赞或观看时长 | [MMoE](#mmoe-多目标排序模型) | 每个目标一列结果 |
| 在精排前筛选候选物品 | [RocketLaunching](#rocket-launching) | `probs_light` |

## 使用流程

### 1. 准备样本 {#tzrec-样本数据格式}

将样本写入 Hive 表，每行包含一组特征和对应的标签。数据文件使用 Parquet 格式，以 `.parquet` 结尾。字段名和类型要与模型定义一致。

以点击预测为例，`training_sample` 表中每行代表一次曝光。

| user_id | item_id | price | clicked |
| --- | --- | --- | --- |
| u01 | i101 | 39.9 | 1 |
| u01 | i102 | 59.0 | 0 |

`clicked` 是标签，1 表示点击，0 表示曝光后未点击。训练前检查标签是否为非空、有限的数值。不同算法对正负样本的要求见[模型算法](#模型算法)。

### 2. 创建模型

用 `CREATE MODEL` 声明字段，用 `label_columns` 指定要预测的列。下面用用户 ID、物品 ID 和价格预测点击概率。

```sql
CREATE MODEL rank_model (
  user_id STRING,
  item_id STRING,
  price FLOAT,
  clicked INT
) WITH (
  'model' = 'tzrec.wide_and_deep',
  'label_columns' = 'clicked'
);
```

选择字段类型时，先区分 ID 和连续数值。

| 特征 | SQL 类型 | 注意事项 |
| --- | --- | --- |
| 用户、物品、品类等 ID | `STRING`、`BIGINT`、`INT` | 字符串按哈希分桶。整数默认只保留 `[0, 1000000)` 内的值，越界映射到 0 |
| 多个标签或兴趣 ID | `ARRAY<STRING>` | 多值整数 ID 先转成字符串数组 |
| 价格、时长等连续数值 | `FLOAT`、`DOUBLE` | 推理使用 float32 |
| 固定长度向量 | `ARRAY<FLOAT>`、`ARRAY<DOUBLE>` | 必须设置维度，例如 `'column.item_vector.value_dim' = '64'` |

### 3. 训练并检查进度

```sql
TRAIN MODEL rank_model CHECKPOINT = 'v1'
ON training_sample
WITH ('num_epochs' = '3');

SHOW CHECKPOINTS rank_model;
```

| 常用训练参数 | 默认值 | 用途 |
| --- | --- | --- |
| `num_epochs` | `1` | 训练轮数 |
| `batch_size` | `8192` | 每个训练进程每批读取的样本数 |
| `sparse_lr`、`dense_lr` | 均为 `0.001` | 稀疏参数和稠密参数的学习率 |
| `eval_input_path` | 未设置 | 验证集路径，例如 `jfs://myjfs/eval/*.parquet` |

每次新训练使用新的版本名。从已有版本[继续训练](../sql.md#train-model)时，若要修改学习率，需同时设置 `'restore_optimizer' = 'false'`。

### 4. 导出并调用服务

等 `v1` 的状态变为 `succeeded` 后导出。再次用 `SHOW CHECKPOINTS rank_model` 确认导出成功，再创建服务。

```sql
EXPORT MODEL rank_model CHECKPOINT = 'v1' ON training_sample;

-- 确认 v1_export 的状态为 succeeded 后执行
CREATE SERVICE `rank-service` ON MODEL rank_model
CHECKPOINT = 'v1_export';
```

服务就绪后，用 [`call_service`](../../guides/model-lifecycle.md#调用模型服务) 传入 `user_id`、`item_id` 和 `price`。结果会追加 `probs` 列，按该列降序排列即可得到推荐顺序。

每次请求最多 4096 行、16 MiB 和 65536 个特征值。超过任一限制时请拆分批次。

## 模型算法

### Wide & Deep {#wide-deep-模型}

[上面的示例](#_2-创建模型)使用 `tzrec.wide_and_deep` 做点击预测。至少提供一个 ID 或分桶特征。连续数值也可以分桶，例如 `'column.price.boundaries' = '10,50,100'`。

| 模型参数 | 默认值 | 用途 |
| --- | --- | --- |
| `embedding_dim` | `16` | ID 和分桶特征的向量维度 |
| `num_buckets` | `1000000` | ID 桶数，单列可用 `column.item_id.bucket_size` 覆盖 |
| `hidden_units` | `512,256,128` | 深层网络各隐藏层的宽度 |

### DeepFM {#deepfm-模型}

如果还想学习品类与用户兴趣等特征之间的两两交互，可以复用上面的样本表，新建模型并将 `model` 设为 `tzrec.deepfm`。所有 ID 和分桶特征的 `embedding_dim` 必须一致。

Wide & Deep 和 DeepFM 都支持 `[0,1]` 内的软标签。使用软标签训练时设置 `enable_train_metrics=false`，计算 AUC 的验证集仍用 0/1 标签。

### DSSM 双塔召回 {#dssm-模型}

DSSM 分别生成用户向量和物品向量，用向量相似度召回候选物品。

**训练集和验证集只保留正样本。** 例如从曝光表中筛出 `clicked = 1` 的记录，写入 `positive_sample`。标签为 0 的行也会被当作正样本，必须提前过滤。

```sql
CREATE MODEL recall_model (
  user_id STRING,
  item_id STRING,
  clicked INT
) WITH (
  'model' = 'tzrec.dssm',
  'label_columns' = 'clicked',
  'user_features' = 'user_id',
  'item_features' = 'item_id'
);

TRAIN MODEL recall_model CHECKPOINT = 'v1' ON positive_sample;
```

默认使用同一批次中其他样本的物品作为负例。若启用物品池采样（`negative_sampling=pool`），还要指定 `item_id_column`，并确保 `negative_pool_size` 大于 `batch_size`。

一次导出会生成两个版本，分别创建服务。更新模型时，用户塔、物品向量和索引要同步更新。

| 导出版本 | 输出列 | 用途 |
| --- | --- | --- |
| `v1_export/item` | `item_tower_emb` | 离线生成物品向量并建立索引 |
| `v1_export/user` | `user_tower_emb` | 在线生成用户向量并查询索引 |

### MMoE 多目标排序 {#mmoe-多目标排序模型}

MMoE 用一个服务同时预测至少两个目标。每行样本都要提供全部标签。二分类标签用 0/1，回归标签用 `FLOAT` 或 `DOUBLE`。

```sql
CREATE MODEL multi_rank (
  user_id STRING,
  item_id STRING,
  clicked INT,
  watch_time FLOAT
) WITH (
  'model' = 'tzrec.mmoe',
  'label_columns' = 'clicked,watch_time',
  'task.watch_time.type' = 'regression'
);
```

本例返回点击概率 `probs_clicked` 和预测观看时长 `y_watch_time`。训练时用 `task.watch_time.weight` 调整时长任务的权重，线上排序时在 SQL 中单独组合两个预测值。

### RocketLaunching 粗排 {#rocket-launching}

需要在精排前缩小候选集时，可以用上面的曝光表，新建模型并将 `model` 设为 `tzrec.rocket_launching`。训练和验证都要保留点击和未点击的曝光记录，不能把未曝光物品当作负样本。

训练时大网络和小网络共同学习，线上只运行小网络。按 `probs_light` 从高到低选出候选物品，再交给精排模型。
