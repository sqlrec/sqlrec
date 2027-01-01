# GBDT 模型

GBDT 用梯度提升决策树做二分类或回归。只有数值特征时，可用 [LightGBM](#lightgbm-模型) 或 [XGBoost](#xgboost-模型)。需要直接使用商品 ID、品类等类别特征时，选 [CatBoost](#catboost-模型)。

## 使用流程

### 1. 准备样本

每行样本包含特征和一个标签。用 `label_columns` 指定标签列，推理时只需提供特征。

| 预测目标 | 标签示例 | `objective` | 输出列 `probs FLOAT` |
| --- | --- | --- | --- |
| 是否点击 | `clicked INT`，取 0 或 1 | `binary`（默认） | 点击概率 |
| 观看时长 | `watch_time FLOAT` | `regression` | 预测时长，单位与标签相同 |

### 2. 创建并训练模型

以点击预测为例，假设 `training_sample` 每行记录一次曝光，用用户近 7 天的点击率和商品价格预测本次是否点击。

```sql
CREATE MODEL click_model (
  user_ctr_7d FLOAT,
  item_price FLOAT,
  clicked INT
) WITH (
  'model' = 'gbdt.lightgbm',
  'label_columns' = 'clicked'
);

TRAIN MODEL click_model CHECKPOINT = 'v1'
ON training_sample
WITH ('learning_rate' = '0.05');
```

三种算法都可以用 `learning_rate` 调整学习率（默认 `0.1`）。评估指标 `metric` 默认是 `auc`，二分类也可用 `logloss`，回归建议用 `rmse`。

### 3. 导出并调用服务

用 `SHOW CHECKPOINTS click_model` 查看进度。等 `v1` 训练成功后执行导出，等 `v1_export` 导出成功后再创建服务。

```sql
EXPORT MODEL click_model CHECKPOINT = 'v1' ON training_sample;

-- 确认 v1_export 的状态为 succeeded 后执行
CREATE SERVICE `click-service` ON MODEL click_model
CHECKPOINT = 'v1_export';
```

服务就绪后，用 [`call_service`](../../guides/model-lifecycle.md#调用模型服务) 获取 `probs`。缺失的数值特征传 `null`，不要用 `0` 代替，模型会把 0 当作有效值。

## 模型算法

### LightGBM {#lightgbm-模型}

`gbdt.lightgbm` 只接受 `FLOAT` 和 `DOUBLE` 特征。上面的示例使用默认树结构，可通过以下参数控制模型复杂度。

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `num_iterations` | `300` | 迭代次数 |
| `max_depth` | `6` | 最大树深度 |
| `num_leaves` | `63` | 每棵树的最大叶子数 |
| `min_data_in_leaf` | `20` | 每个叶子节点的最少样本数 |

### XGBoost {#xgboost-模型}

使用相同的浮点特征时，新建模型并将 `model` 设为 `gbdt.xgboost` 即可。迭代次数和树深度沿用上表的前两个参数。用 `min_child_weight` 控制子节点的最小权重和，默认值为 `1`。

### CatBoost {#catboost-模型}

`gbdt.catboost` 将 `STRING`、`INT`、`BIGINT` 视为类别。商品 ID 可以保留整数类型，价格、年龄等连续数值请用 `FLOAT` 或 `DOUBLE`。

```sql
CREATE MODEL category_model (
  item_id BIGINT,
  category STRING,
  item_price FLOAT,
  clicked INT
) WITH (
  'model' = 'gbdt.catboost',
  'label_columns' = 'clicked'
);
```

调整树的数量和深度时，使用 CatBoost 专用的 `cb_iterations`（默认 `1000`）和 `cb_depth`（默认 `6`）。
