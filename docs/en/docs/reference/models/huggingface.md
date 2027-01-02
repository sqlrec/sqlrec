# Hugging Face Transformers Models

Use `huggingface.transformers` to deploy a pretrained model from the Hugging Face Hub. `TRAIN MODEL` downloads the model without a training table. Once the download succeeds, create the service directly and skip `EXPORT MODEL`.

## Workflow

### 1. Choose a Task

Set `repo_id` to the model repository and `task` to the task you want to run. Declare the input column as `STRING`.

| Task | `task` | Input column setting | `call_service` output |
| --- | --- | --- | --- |
| Text embeddings | `embedding` | `text_column` | `embedding ARRAY<FLOAT>` |
| Image embeddings | `image-embedding` | `image_column`, containing an HTTP or HTTPS URL | `embedding ARRAY<FLOAT>` |
| Text classification | `text-classification` | `text_column` | `label STRING`, `score FLOAT` |
| Text generation | `text-generation` | `prompt_column` | `generated_text STRING` |

### 2. Download the Model

This example generates embeddings for product titles in the `title` column.

```sql
CREATE MODEL text_embedding_model (
  title STRING
) WITH (
  'model' = 'huggingface.transformers',
  'task' = 'embedding',
  'repo_id' = 'intfloat/multilingual-e5-small',
  'text_column' = 'title'
);

TRAIN MODEL text_embedding_model CHECKPOINT = 'v1'
WITH ('revision' = 'main');

SHOW CHECKPOINTS text_embedding_model;
```

`v1` is the checkpoint name in SQLRec. Set `revision` to a Hub branch, tag, or commit. It defaults to `main`. For private models, use `hf_token_secret` to reference the Kubernetes Secret containing the access token.

### 3. Create the Service

When `v1` reaches `succeeded`, create the service from that checkpoint.

```sql
CREATE SERVICE `text-embedding-service`
ON MODEL text_embedding_model CHECKPOINT = 'v1'
WITH ('inference_batch_size' = '32');
```

All tasks support [`call_service`](../../guides/model-lifecycle.md#call-a-model-service). In this example, pass a table containing `title`. The result includes an additional `embedding` column.

## Common Settings

Set inference options in `CREATE SERVICE ... WITH`. If the model and service both specify an inference option, the service setting takes precedence.

| Goal | Setting |
| --- | --- |
| Adjust inference batch size | `inference_batch_size` defaults to `8` |
| Use a GPU | If the cluster has a GPU available, set `'device' = 'cuda'` and `'pod_gpu' = '1'` |
| Generate text embeddings | `pooling` defaults to `mean` and `normalize` to `true` |
| Restrict image sources | Set `image_url_allowed_hosts` to a comma-separated list of allowed hostnames |
| Classify text pairs | Declare a second input column in the model and specify its name in `text_pair_column` |
| Limit generated text length | `max_new_tokens` defaults to `128` |

Linux AMD64 and ARM64 nodes use the same `sqlrec/transformers:${SQLREC_VERSION}` tag. The default `device=auto` uses a GPU when CUDA is available in the pod and falls back to CPU otherwise. GPU nodes need an [NVIDIA driver compatible with CUDA 13.0](https://docs.nvidia.com/deploy/cuda-compatibility/latest/minor-version-compatibility.html).

## OpenAI-Compatible Endpoints

Text embedding and text generation services expose the following endpoints by default. Use `GET /v1/models` to look up the model alias. It defaults to the SQL model name. Set `served_model_name` to change it.

| Task | Endpoint | SQL function |
| --- | --- | --- |
| Text embeddings | `POST /v1/embeddings` | `llm_embed_text` |
| Text generation | `POST /v1/chat/completions` | `llm_complete` |

This query calls the service above once per product title. Replace `<namespace>` with your Kubernetes namespace and use the text prefix your model requires.

```sql
SELECT item_id, llm_embed_text(
  'http://text-embedding-service.<namespace>.svc.cluster.local:80/v1/embeddings',
  '', 'text_embedding_model', CONCAT('passage: ', title), '{}'
) AS embedding
FROM items;
```

- **Embeddings** accept a nonblank string or an array of nonblank strings and preserve the original vector dimensions.
- **Chat** requires a model with a chat template. It supports a single user text message and a non-streaming response. Use `/predict` for plain prompts.
- **Authentication** via `openai_api_key_secret` applies only to `/v1/*`. When enabled, replace the empty key in the example with the key from your execution context.
- **Concurrency** is limited to one inference request per pod. If you receive HTTP 429, reduce SQL concurrency or increase the number of service replicas.

See [Remote model functions](../udf/scalar-functions.md#remote-model-functions) for more examples.
