# GBDT Models

Gradient-boosted decision trees (GBDTs) support binary classification and regression. Use [LightGBM](#lightgbm-model) or [XGBoost](#xgboost-model) for numeric features. Choose [CatBoost](#catboost-model) to use categorical features such as product IDs and categories directly.

## Workflow

### 1. Prepare the Training Data

Each row contains features and one label. Set `label_columns` to the name of the label column. At inference time, supply only the features.

| Prediction | Example label | `objective` | Output (`probs FLOAT`) |
| --- | --- | --- | --- |
| Whether a user clicks | `clicked INT`, either 0 or 1 | `binary` (default) | Click probability |
| Watch time | `watch_time FLOAT` | `regression` | Predicted watch time in the same units as the label |

### 2. Create and Train the Model

In this example, each row in `training_sample` represents one impression. The model uses the user's click-through rate over the past seven days and the item price to predict a click.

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

All three algorithms accept `learning_rate` (default `0.1`). The evaluation metric (`metric`) defaults to `auc`. You can also use `logloss` for binary classification. For regression, use `rmse`.

### 3. Export the Model and Call the Service

Check progress with `SHOW CHECKPOINTS click_model`. Export after `v1` finishes training. Create the service once `v1_export` succeeds.

```sql
EXPORT MODEL click_model CHECKPOINT = 'v1' ON training_sample;

-- Wait until v1_export has status succeeded before running this statement.
CREATE SERVICE `click-service` ON MODEL click_model
CHECKPOINT = 'v1_export';
```

Once the service is ready, use [`call_service`](../../guides/model-lifecycle.md#call-a-model-service) to get `probs`. Pass `null` for missing numeric features. The model treats `0` as a valid value.

## Algorithms

### LightGBM {#lightgbm-model}

`gbdt.lightgbm` accepts only `FLOAT` and `DOUBLE` features. The example above uses the default tree settings. Adjust these parameters to control model complexity.

| Parameter | Default | Purpose |
| --- | --- | --- |
| `num_iterations` | `300` | Number of boosting iterations |
| `max_depth` | `6` | Maximum tree depth |
| `num_leaves` | `63` | Maximum leaves per tree |
| `min_data_in_leaf` | `20` | Minimum samples per leaf |

### XGBoost {#xgboost-model}

To reuse the same floating-point features, create a model with `model` set to `gbdt.xgboost`. The first two parameters above control iterations and tree depth. Set `min_child_weight` to control the minimum sum of weights in a child node (default `1`).

### CatBoost {#catboost-model}

`gbdt.catboost` treats `STRING`, `INT`, and `BIGINT` features as categories. You can keep integer product IDs. Use `FLOAT` or `DOUBLE` for continuous values such as price or age.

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

Use the CatBoost parameters `cb_iterations` (default `1000`) and `cb_depth` (default `6`) to adjust the number and depth of the trees.
