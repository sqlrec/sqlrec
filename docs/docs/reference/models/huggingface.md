# Hugging Face Transformers 模型

用 `huggingface.transformers` 部署 Hub 上的预训练模型。`TRAIN MODEL` 负责下载模型，无需训练表。下载成功后直接创建服务，跳过 `EXPORT MODEL`。

## 使用流程

### 1. 选择任务

用 `repo_id` 指定模型仓库，用 `task` 选择任务。输入列声明为 `STRING`。

| 任务 | `task` | 输入列参数 | `call_service` 输出 |
| --- | --- | --- | --- |
| 文本向量 | `embedding` | `text_column` | `embedding ARRAY<FLOAT>` |
| 图片向量 | `image-embedding` | `image_column`，内容为 HTTP 或 HTTPS 地址 | `embedding ARRAY<FLOAT>` |
| 文本分类 | `text-classification` | `text_column` | `label STRING`、`score FLOAT` |
| 文本生成 | `text-generation` | `prompt_column` | `generated_text STRING` |

### 2. 下载模型

以生成商品标题向量为例，输入列为 `title`。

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

`v1` 是 SQLRec 中的版本名。`revision` 指定 Hub 上的分支、标签或提交，默认 `main`。下载私有模型时，用 `hf_token_secret` 引用保存访问令牌的 Kubernetes Secret。

### 3. 创建服务

等 `v1` 的状态变为 `succeeded`，直接使用该版本创建服务。

```sql
CREATE SERVICE `text-embedding-service`
ON MODEL text_embedding_model CHECKPOINT = 'v1'
WITH ('inference_batch_size' = '32');
```

所有任务都可以通过 [`call_service`](../../guides/model-lifecycle.md#调用模型服务) 调用。上例传入 `title` 列，返回的表会追加 `embedding` 列。

## 常用配置

在 `CREATE SERVICE ... WITH` 中设置推理参数。若模型和服务都指定了同一推理参数，优先使用服务的设置。

| 需求 | 配置方式 |
| --- | --- |
| 调整推理批次 | `inference_batch_size` 默认 `8` |
| 使用 GPU | 集群有可用 GPU 时，设置 `'device' = 'cuda'` 和 `'pod_gpu' = '1'` |
| 生成文本向量 | `pooling` 默认 `mean`，`normalize` 默认 `true` |
| 限制图片来源 | `image_url_allowed_hosts` 填允许访问的完整主机名，多个用逗号分隔 |
| 对成对文本分类 | 在模型中声明第二个输入列，用 `text_pair_column` 指定列名 |
| 控制生成长度 | `max_new_tokens` 默认 `128` |

Linux AMD64 和 ARM64 共用 `sqlrec/transformers:${SQLREC_VERSION}`。默认 `device=auto`，Pod 内有可用的 CUDA 设备时使用 GPU，否则使用 CPU。GPU 节点需要[兼容 CUDA 13.0 的 NVIDIA 驱动](https://docs.nvidia.com/deploy/cuda-compatibility/latest/minor-version-compatibility.html)。

## OpenAI 兼容接口

文本向量和文本生成服务默认支持以下接口。用 `GET /v1/models` 查询模型别名，默认与 SQL 模型名相同，可通过 `served_model_name` 修改。

| 任务 | 接口 | SQL 函数 |
| --- | --- | --- |
| 文本向量 | `POST /v1/embeddings` | `llm_embed_text` |
| 文本生成 | `POST /v1/chat/completions` | `llm_complete` |

下面用上文的服务逐行生成商品标题向量。将 `<namespace>` 换成实际命名空间，并按模型要求添加文本前缀。

```sql
SELECT item_id, llm_embed_text(
  'http://text-embedding-service.<namespace>.svc.cluster.local:80/v1/embeddings',
  '', 'text_embedding_model', CONCAT('passage: ', title), '{}'
) AS embedding
FROM items;
```

- **文本向量**接受非空白字符串或字符串数组，保留原始向量维度。
- **聊天**要求模型带有聊天模板，仅支持一条用户文本消息和非流式回复。普通提示词可用 `/predict`。
- **鉴权**通过 `openai_api_key_secret` 配置，仅覆盖 `/v1/*`。启用后，将示例中的空密钥替换为执行上下文提供的密钥。
- **并发**方面，每个 Pod 同时处理一个推理请求。遇到 HTTP 429 时，降低 SQL 并发或增加服务副本。

更多调用示例见[远程模型函数](../udf/scalar-functions.md#远程模型函数)。
