# SQLRec model quality

The benchmark trains, exports and deploys each model through SQLRec SQL.
It publishes a SQL function as a REST API and calls that API for predictions.
Two-tower runs also write and search item embeddings through the SQLRec Milvus
connector. Ranking runs do not require Milvus.

## Quick start

Run from the repository root with an existing SQLRec deployment.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r benchmark/model_quality/requirements.txt
source deploy/env.sh

# Prepare and register the training tables once per dataset version.
python -m benchmark.model_quality.prepare --dataset movielens100k --upload

# Run one ranking model and one retrieval model.
python -m benchmark.model_quality --dataset movielens100k --model deepfm
python -m benchmark.model_quality --dataset movielens100k --model dssm

# Prepare all four datasets and run the full validation sets.
python -m benchmark.model_quality.prepare --dataset all --upload
python -m benchmark.model_quality --model all --full-eval --save-predictions
```

Omit `--upload` to prepare files locally. Evaluation requires registered tables.
Choose `--model` or `--model-config`. Omitting `--dataset` selects all compatible
built-in datasets. Choose `movielens100k`, `kuairand`, `kuairec` or `criteo1m`
to run a single dataset. An explicit unsupported pair fails before connecting.
The official `--model all` matrix has 28 combinations and 29 task rows because
MMoE reports click and long_view separately.

## Custom models

Copy a file from [configs/models](configs/models) or save this as `my_deepfm.yaml`.

```yaml
name: my_deepfm
type: ranking
model: tzrec.deepfm
view: ranking
parameters:
  embedding_dim: 16
  hidden_units: "128,64,32"
  batch_size: 256
  num_workers: 1
  num_epochs: 5
  sparse_lr: 0.01
output:
  score: probs
```

```bash
python -m benchmark.model_quality.prepare --dataset movielens100k --upload
python -m benchmark.model_quality --dataset movielens100k --model-config ./my_deepfm.yaml
```

- `name` labels the run. Use lowercase identifiers with underscores. Set `model` to an implementation in your deployed TZRec or GBDT image.
- `view` selects the training table. Use `features` for an explicit subset or `include_features` to enable optional history rates.
- `parameters` contains SQLRec options. Quote comma-separated layer sizes. Check `datasets.<id>` for overrides when copying a bundled model.
- `numeric_normalizer` applies to FLOAT and DOUBLE inputs unless a column has an explicit normalizer.
- The benchmark derives labels, seed, image version, tower inputs and binary task types. Default string bucket sizes use training data and the served item catalog for item towers.

### Ranking

Map `score` to a probability column. For multiple tasks, map each task ID to a probability column as in [MMoE](configs/models/mmoe.yaml). Saved predictions retain native SQLRec column names.

### Two-tower retrieval

Copy [DSSM](configs/models/dssm.yaml). Set `type: retrieval`, `view: recall`, a positive `parameters.output_dim` and both `user_embedding` and `item_embedding` output mappings. The full-catalog path supports up to 16,384 eligible items.

## Configuration

### Training and data versions

[Model YAML files](configs/models) contain parameters and overrides. [Dataset YAML files](configs/datasets) describe sources, splits, labels, features and views. The benchmark matches the model’s requested view against the views declared by each dataset.

Training uses the full training split and seed 123. Neural models default to one epoch and trees to 100 iterations. DSSM uses pool negative sampling. On Criteo, LightGBM and XGBoost use 13 numeric inputs. CatBoost and neural rankers use all 39 features.

Data defaults to `data/` in this directory. Override it with `--data-root` or `BENCH_DATA_ROOT`. Each version and view has one external Hive table under `<storage>/datasets/<dataset>/<fingerprint>/<view>`. Repeat `--upload` to check and reuse tables. Inspect interrupted uploads manually.

The benchmark checks checksums, types, locations and row counts. A reader change affects its own dataset. Shared preparation changes may require preparing all datasets again.

### Cluster settings

Source [deploy/env.sh](../../deploy/env.sh) before running. Override the following
variables for other deployments.

| Setting | Variables and defaults |
| --- | --- |
| SQLRec | `NODE_IP`, `SQLREC_THRIFT_PORT` (30000), `SQLREC_REST_PORT` (30001) |
| Warehouse and vector store | `KYUUBI_PORT` (30009), `MILVUS_PORT` (30022) |
| Authentication | `AUTH_ENABLED`, `AUTH_USERNAME`, `AUTH_PASSWORD`, `SQLREC_BENCH_MILVUS_TOKEN` |
| Shared storage | `BENCH_STORAGE_ROOT`, `BENCH_FS_URI` or Hadoop's `core-site.xml` |
| Training | `BENCH_TRAIN_CPU` (2), `BENCH_TRAIN_MEMORY` (4Gi) |
| Serving | `BENCH_SERVICE_CPU` (1), `BENCH_SERVICE_MEMORY` (2Gi) |
| Images | `BENCH_TZREC_VERSION` and `BENCH_GBDT_VERSION` default to `${SQLREC_VERSION}-cpu` |
| Runtime | `NAMESPACE`, `HADOOP_BIN`, `KUBECTL_BIN` |

SQLRec uses Thrift CUSTOM and HTTP Basic authentication by default. Use
`AUTH_ENABLED=false` only with an anonymous server. Kyuubi and Milvus
authenticate separately. Keep credentials out of model YAML and SQL logs.
The TZRec image must support native pool negative sampling. Ranking requests
contain up to 512 rows and require `REST_MAX_CONTENT_LENGTH=1048576` or larger.

## Evaluation

The default sample uses up to 20,000 validation rows or 1,000 queries.
Sampling uses stable IDs and is independent of labels. Use `--full-eval` for
all validation rows or queries. Models run sequentially.

| Task | Metrics | Checks |
| --- | --- | --- |
| Ranking | AUC ↑ and LogLoss ↓ per task | Every row ID appears once with a finite probability. Single-class AUC is N/A. |
| Retrieval | Recall@50 ↑ and NDCG@50 ↑ | Every query has a response, including empty lists. Items must be eligible, distinct and score-ordered. |

Retrieval loads all eligible items in batches of 256. Writes are never
automatically retried. Four concurrent API clients query a FLAT inner-product
index. SQL filters candidates and sorts ties by item ID. KuaiRec limits each
query to held-out observed items. MovieLens excludes seen items. KuaiRand
uses its full eligible catalog. The report counts queries without positives
separately and excludes them from the metric averages.

See [Model Quality Test](../../docs/en/docs/performance/model-benchmark.md)
for dataset protocols, model settings and historical results.

## Results and cleanup

Each run creates a timestamped directory in `runs/`. Use `--output` for a
different parent or `--run-dir` for an exact new directory.

| File | Contents |
| --- | --- |
| `summary.md` | Scores, sample counts, stage timings, completion status and errors |
| `results.json` | Metrics, coverage, data versions and timings for automated reports |
| `environment.json` | Endpoints, resource settings and credential variable names |
| `<dataset>/<model>/config.json` | Resolved parameters, features, tasks and outputs |
| `statements.sql` and `resources.json` in each model directory | Executed SQL, operation IDs, checkpoint statuses and service identities |
| Optional `predictions.parquet` | Row IDs and probabilities, or query IDs, item IDs and scores. Empty lists use null item and score. |

`COMPLETED` means execution, prediction checks and service release succeeded.
There is no quality threshold. Training and export require successful public
SQL checkpoints, including both towers for retrieval.

On failure or interruption, the benchmark stops and attempts to release the
current services through SQLRec. It checks Kubernetes for removal and retains
models, checkpoints, APIs and indexes for inspection. It does not cancel
training jobs or replay uncertain writes. After a forced shutdown, inspect
`resources.json` before manually releasing outstanding services.

## Code structure

Start with `run_model` in [__main__.py](__main__.py). Follow the model SQL in
[resources.py](resources.py), the ranking and retrieval APIs in
[predict.py](predict.py), then the metrics and reports in [evaluate.py](evaluate.py).

[config.py](config.py) resolves model settings. [datasets.py](datasets.py) reads
the four raw datasets. [prepare.py](prepare.py) produces training views.
[data.py](data.py) loads samples and checks Hive tables.

Run local contract tests without a cluster using
`python -m unittest discover -s benchmark/model_quality/tests -v`.
