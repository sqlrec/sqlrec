# Recommendation Models (TZRec)

| Task | Model | Output |
| --- | --- | --- |
| Rank items by click probability | [Wide & Deep](#wide-deep-model), [DeepFM](#deepfm-model) | `probs` |
| Retrieve similar items | [DSSM](#dssm-model) | User and item embeddings |
| Predict multiple outcomes such as clicks, likes, and watch time | [MMoE](#mmoe-multi-target-ranking) | One column per target |
| Narrow the candidate set before final ranking | [RocketLaunching](#rocket-launching) | `probs_light` |

## Workflow

### 1. Prepare the Training Data {#tzrec-sample-data-formats}

Store the samples in a Hive table with one set of features and corresponding labels per row. Use Parquet files ending in `.parquet`. Match the column names and types to the model definition.

For click prediction, each row in `training_sample` represents one impression.

| user_id | item_id | price | clicked |
| --- | --- | --- | --- |
| u01 | i101 | 39.9 | 1 |
| u01 | i102 | 59.0 | 0 |

The label `clicked` is 1 if the user clicked the item and 0 if the user saw it without clicking. Before training, check that every label is a finite, non-null number. See [Algorithms](#algorithms) for each model's requirements for positive and negative samples.

### 2. Create the Model

Declare the fields in `CREATE MODEL` and set `label_columns` to the column you want to predict. This example uses the user ID, item ID, and price to predict click probability.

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

Choose a SQL type based on what each feature represents.

| Feature | SQL type | How to use it |
| --- | --- | --- |
| User, item, or category ID | `STRING`, `BIGINT`, `INT` | Strings are hashed into buckets. By default, integer IDs in `[0, 1000000)` retain their values. Other IDs map to 0 |
| Multiple tags or interest IDs | `ARRAY<STRING>` | Convert arrays of integer IDs to string arrays |
| Continuous values such as price or duration | `FLOAT`, `DOUBLE` | Inference uses float32 |
| Fixed-length vector | `ARRAY<FLOAT>`, `ARRAY<DOUBLE>` | Specify the dimension, for example `'column.item_vector.value_dim' = '64'` |

### 3. Train and Check Progress

```sql
TRAIN MODEL rank_model CHECKPOINT = 'v1'
ON training_sample
WITH ('num_epochs' = '3');

SHOW CHECKPOINTS rank_model;
```

| Training parameter | Default | Purpose |
| --- | --- | --- |
| `num_epochs` | `1` | Number of passes over the training data |
| `batch_size` | `8192` | Samples per batch for each training process |
| `sparse_lr`, `dense_lr` | `0.001` each | Learning rates for sparse and dense parameters |
| `eval_input_path` | Unset | Validation data path, for example `jfs://myjfs/eval/*.parquet` |

Use a new checkpoint name for each new run. To change the learning rate when [continuing training](../sql.md#train-model) from an existing checkpoint, also set `'restore_optimizer' = 'false'`.

### 4. Export the Model and Call the Service

Export when `v1` reaches `succeeded`. Run `SHOW CHECKPOINTS rank_model` again to confirm the export succeeded before creating the service.

```sql
EXPORT MODEL rank_model CHECKPOINT = 'v1' ON training_sample;

-- Wait until v1_export has status succeeded before running this statement.
CREATE SERVICE `rank-service` ON MODEL rank_model
CHECKPOINT = 'v1_export';
```

Once the service is ready, pass `user_id`, `item_id`, and `price` to [`call_service`](../../guides/model-lifecycle.md#call-a-model-service). Sort the results by the new `probs` column in descending order to rank the items.

Each request can contain up to 4,096 rows, 16 MiB of data, and 65,536 feature values. Split the batch if it exceeds any of these limits.

## Algorithms

### Wide & Deep {#wide-deep-model}

The [click prediction example](#_2-create-the-model) uses `tzrec.wide_and_deep`. Include at least one ID or bucketed feature. To bucket a continuous value such as price, set `'column.price.boundaries' = '10,50,100'`.

| Model parameter | Default | Purpose |
| --- | --- | --- |
| `embedding_dim` | `16` | Embedding dimension for IDs and bucketed features |
| `num_buckets` | `1000000` | Number of ID buckets. Override it for a specific column with a setting such as `column.item_id.bucket_size` |
| `hidden_units` | `512,256,128` | Width of each hidden layer in the deep network |

### DeepFM {#deepfm-model}

To learn pairwise interactions such as those between item categories and user interests, reuse the same training table and create a model with `model` set to `tzrec.deepfm`. All IDs and bucketed features must share the same `embedding_dim`.

Wide & Deep and DeepFM both accept soft labels in `[0,1]`. When training with soft labels, set `enable_train_metrics=false`. Use 0/1 labels in the validation set to calculate AUC.

### DSSM for Two-Tower Retrieval {#dssm-model}

DSSM generates separate user and item embeddings and retrieves candidates by vector similarity.

**Keep only positive pairs in both training and validation data.** For example, select rows where `clicked = 1` from the impressions table and write them to `positive_sample`. Filter out rows labeled 0 beforehand because DSSM treats every pair as positive.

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

By default, DSSM uses items from other samples in the same batch as negatives. To sample from an item pool (`negative_sampling=pool`), specify `item_id_column` and set `negative_pool_size` above `batch_size`.

Each export produces two checkpoints. Create a separate service for each one. When switching model versions, update the user tower, item embeddings, and index together.

| Export checkpoint | Output column | Purpose |
| --- | --- | --- |
| `v1_export/item` | `item_tower_emb` | Generate item embeddings offline and build the index |
| `v1_export/user` | `user_tower_emb` | Generate user embeddings online and query the index |

### MMoE for Multi-Target Ranking {#mmoe-multi-target-ranking}

MMoE predicts two or more targets through a single service. Every sample must include all labels. Use 0/1 labels for binary classification and `FLOAT` or `DOUBLE` labels for regression.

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

This example returns click probability (`probs_clicked`) and predicted watch time (`y_watch_time`). Set `task.watch_time.weight` to adjust the weight of watch time during training. For online ranking, combine the two predictions separately in SQL.

### RocketLaunching for Pre-Ranking {#rocket-launching}

To narrow the candidate set before final ranking, reuse the impressions table and create a model with `model` set to `tzrec.rocket_launching`. Include both clicked and unclicked impressions in training and validation. Exclude items the user never saw from the negative samples.

A large and a small network train together. Only the small network runs online. Sort by `probs_light` in descending order and pass the top candidates to the final ranking model.
