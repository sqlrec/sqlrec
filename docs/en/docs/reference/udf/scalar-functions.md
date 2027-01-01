# Scalar Functions

Scalar functions are used in expressions such as `SELECT`, `WHERE`, and `ORDER BY`, and return one value for each input row. SQLRec provides both Calcite standard functions and built-in scalar functions for recommendation workloads.

For Flink SQL and Spark SQL, see the [UDF class names](#sqlrec-built-in-scalar-functions) and [SQL examples](./index.md#registration).

## Calcite Built-in Functions

In addition to SQLRec's own UDFs, regular `SELECT` queries can directly use the Apache Calcite 1.32.0 standard functions bundled with SQLRec. They do not need to be registered with `CREATE FUNCTION`.

```sql
SELECT ABS(-10), POWER(2, 3), UPPER('sqlrec');

SELECT category,
       COUNT(*) AS item_count,
       ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC) AS row_num
FROM candidates
GROUP BY category, score;

SELECT JSON_VALUE('{"item_id": 1001}', 'strict $.item_id');
```

The following table lists the main functions currently verified by SQLRec. The function names are representative; refer to the Calcite SQL documentation for accepted argument types and exact syntax.

| Category | Functions |
|----------|-----------|
| Numeric | `ABS`, `ACOS`, `ASIN`, `ATAN`, `ATAN2`, `CBRT`, `CEIL`, `COS`, `COT`, `DEGREES`, `EXP`, `FLOOR`, `LN`, `LOG10`, `MOD`, `PI`, `POWER`, `RADIANS`, `RAND`, `RAND_INTEGER`, `ROUND`, `SIGN`, `SIN`, `SQRT`, `TAN`, `TRUNCATE` |
| VARCHAR | `ASCII`, `CHAR_LENGTH`, `CHARACTER_LENGTH`, `UPPER`, `LOWER`, `INITCAP`, `POSITION`, `OVERLAY`, `REPLACE`, `SUBSTRING`, `TRIM`, and the `\|\|` concatenation operator |
| Null handling and conversion | `COALESCE`, `NULLIF`, `CAST`, `CASE` |
| Date and time | `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `EXTRACT`, `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAYOFYEAR`, `DAYOFMONTH`, `DAYOFWEEK`, `HOUR`, `MINUTE`, `SECOND`, `LAST_DAY`, `TIMESTAMPADD`, `TIMESTAMPDIFF` |
| Collections | `ARRAY`, `MAP`, and `MULTISET` constructors, collection item access, `CARDINALITY`, and `ELEMENT` |
| Aggregate | `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `EVERY`, `SOME`, `ANY_VALUE`, `SINGLE_VALUE`, `MODE`, `APPROX_COUNT_DISTINCT`, `BIT_AND`, `BIT_OR`, `BIT_XOR`, `COLLECT`, `LISTAGG`, `FUSION`, `INTERSECTION` |
| Statistical aggregate | `STDDEV`, `STDDEV_POP`, `STDDEV_SAMP`, `VARIANCE`, `VAR_POP`, `VAR_SAMP`, `COVAR_POP`, `COVAR_SAMP`, `REGR_COUNT`, `REGR_SXX`, `REGR_SYY` |
| Grouping and window | `GROUPING`, `GROUPING_ID`, `GROUP_ID`, `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, `LEAD`, `LAG` |
| JSON | `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY`, `JSON_OBJECT`, `JSON_ARRAY`, `JSON_OBJECTAGG`, `JSON_ARRAYAGG`, `JSON_TYPE`, `JSON_DEPTH`, `JSON_LENGTH`, `JSON_KEYS`, `JSON_PRETTY`, `JSON_REMOVE`, `JSON_STORAGE_SIZE` |

Be aware of the following limitations:

- `PI` is a niladic function. Use `SELECT PI`, not `PI()`.
- SQLRec currently registers only Calcite's standard operator table. It does not register the MySQL, PostgreSQL, Oracle, Spark, or BigQuery `SqlLibrary` extensions. MySQL-style lexical parsing does not automatically enable dialect-specific functions such as `IFNULL`, `DATE_FORMAT`, or `NVL`.
- `CUME_DIST`, `PERCENT_RANK`, `PERCENTILE_CONT`, and `PERCENTILE_DISC` currently cannot be converted to an executable Enumerable plan.
- The runtime context required by `LOCALTIME`, `LOCALTIMESTAMP`, `USER`, `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`, and `CURRENT_SCHEMA` is not fully provided yet.
- SQLRec excludes `BINARY`, `VARBINARY`, and the `BYTES` alias from supported column types, including nested types in arrays and maps.
- `TUMBLE`, `HOP`, `SESSION`, and functions specific to `MATCH_RECOGNIZE` are not ordinary scalar UDFs and do not currently have an end-to-end SQLRec support guarantee.

References:

- [Apache Calcite SQL language and built-in function reference](https://calcite.apache.org/docs/reference.html)

The Calcite reference may describe a newer version than the one used by SQLRec and also includes dialect extensions. Use the verified list above and the project's actual Calcite dependency version when determining whether a function is available in SQLRec.

## SQLRec Built-in Scalar Functions

For Flink SQL and Spark SQL, prefix the class name with `com.sqlrec.udf.scalar.` and follow the [registration examples](./index.md#registration). A dash marks a SQLRec-only implementation. Both `ip` and `inner_product` use `IpFunction`. Register each name you intend to call.

| Purpose | Functions | Flink / Spark Hive UDF class |
| --- | --- | --- |
| Array predicates | [`array_contains`](#array-contains), [`array_contains_all`](#array-contains-all), [`array_contains_any`](#array-contains-any) | — |
| Random vector | [`random_vec`](#random-vec) | `RandomVecFunction` |
| Normalization | [`l2_norm`](#l2-norm) | `L2NormFunction` |
| Inner product | [`ip`](#ip), [`inner_product`](#vector-search) | `IpFunction` |
| Cosine similarity | [`cosine`](#vector-search) | `CosineFunction` |
| Squared L2 distance | [`l2`](#vector-search) | `L2Function` |
| Text search | [`text_match`](#text-search), [`text_match_all`](#text-search), [`text_match_phrase`](#text-search), [`text_score`](#text-search) | — |
| Request identifiers | [`uuid`](#uuid) | `UuidFunction` |
| Execution variables | [`get`](#get) | — |
| HTTP requests | [`http_post`](#http-post) | `HttpPostFunction` |
| Text embedding | [`llm_embed_text`](#remote-model-functions) | `LlmEmbedTextFunction` |
| Text generation | [`llm_complete`](#remote-model-functions) | `LlmCompleteFunction` |
| Image embedding | [`ark_embed_image`](#remote-model-functions) | `ArkEmbedImageFunction` |

Numeric array predicates compare values across numeric types; `INT 1` and `BIGINT 1` match without losing large integer precision. Strings are not converted to numbers.

### array_contains

Array contains function that checks if an array contains a specified element.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `list` | ARRAY | Input array |
| `element` | ANY | Element to check |

**Return Value**: Returns `true` if the array contains the element, `false` otherwise; returns `null` if either parameter is `null`.

**Usage Example**:

```sql
-- Check if user tags contain 'vip'
SELECT
    user_id,
    array_contains(tags, 'vip') AS is_vip
FROM user_info;

-- Filter users with specific tag
SELECT *
FROM user_info
WHERE array_contains(tags, 'active') = true;
```

---

### array_contains_all

Array contains all function that checks if an array contains all specified elements.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `list` | ARRAY | Input array |
| `elements` | ARRAY | List of elements to check |

**Return Value**: Returns `true` if the array contains all specified elements, `false` otherwise; returns `null` if either parameter is `null`.

**Usage Example**:

```sql
-- Check if user has multiple tags
SELECT
    user_id,
    array_contains_all(tags, ARRAY['vip', 'active']) AS is_vip_active
FROM user_info;

-- Filter users with all specified tags
SELECT *
FROM user_info
WHERE array_contains_all(tags, ARRAY['premium', 'verified']) = true;
```

---

### array_contains_any

Array contains any function that checks if an array contains any of the specified elements.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `list` | ARRAY | Input array |
| `elements` | ARRAY | List of elements to check |

**Return Value**: Returns `true` if the array contains any of the specified elements, `false` otherwise; returns `null` if either parameter is `null`.

**Usage Example**:

```sql
-- Check if user has any VIP level
SELECT
    user_id,
    array_contains_any(levels, ARRAY['gold', 'platinum', 'diamond']) AS is_high_level
FROM user_info;

-- Filter users with any of the specified tags
SELECT *
FROM user_info
WHERE array_contains_any(tags, ARRAY['new_user', 'trial']) = true;
```

---

### random_vec

Random vector generation function that generates a normalized random vector of specified dimension.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `dimension` | INT | Vector dimension, must be a positive integer |

**Return Value**: Returns a normalized random vector (`ARRAY<DOUBLE>`), with L2 norm equal to 1.

**Usage Example**:

```sql
-- Generate a 64-dimensional random vector
SELECT
    user_id,
    random_vec(64) AS random_embedding
FROM user_info;

-- Generate random vectors for cold-start users
CACHE TABLE cold_start_users AS
SELECT
    user_id,
    random_vec(128) AS user_embedding
FROM new_users;

-- Read the dimension from an execution variable, defaulting to 128
SELECT random_vec(`get`('embedding_dim', 128));
```

**Notes**:
- Dimension must be a positive integer
- Generated vector is already normalized and can be used directly for similarity calculation

---

### uuid

UUID generation function that generates a random UUID string.

**Return Value**: Returns a random UUID string, format like `ee073e63-b74a-4c7e-8fea-60459729099c`.

**Usage Example**:

```sql
-- Generate request ID
CACHE TABLE request_meta AS
SELECT
    user_id,
    CAST(CURRENT_TIMESTAMP AS BIGINT) AS req_time,
    uuid() AS req_id
FROM user_info;
```

---

### l2_norm

L2 normalization function that performs L2 normalization on vectors.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `vector` | ARRAY | Input vector, must be a list of numbers |

**Return Value**: Returns normalized vector (`ARRAY<DOUBLE>`), making the vector's L2 norm equal to 1.

**Usage Example**:

```sql
-- Normalize user vectors
CACHE TABLE normalized_user AS
SELECT
    user_id,
    l2_norm(user_embedding) AS normalized_embedding
FROM user_features;
```

---

### ip

Inner product calculation function that calculates the inner product (dot product) of two vectors.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `emb1` | ARRAY | First vector, must be a list of numbers |
| `emb2` | ARRAY | Second vector, must be a list of numbers |

**Return Value**: Returns inner product of two vectors (`DOUBLE`).

**Usage Example**:

```sql
-- Calculate inner product of user vector and item vector
SELECT
    user_id,
    item_id,
    ip(user_embedding, item_embedding) AS similarity
FROM user_item_pairs;
```

### Vector search functions {#vector-search}

`cosine(emb1, emb2)` returns cosine similarity, and `l2(emb1, emb2)` returns squared L2 distance. Each takes two numeric arrays and returns a `DOUBLE`.

Join the requests to the Milvus table with `JOIN ... ON TRUE`. Each request gets its own top K results. Use one vector scoring expression in `ORDER BY` and match the explicit metric to the vector index. Specify `LIMIT K` or `FETCH FIRST K ROWS ONLY` with a positive integer literal. Omit `OFFSET` or use `OFFSET 0`. See the [search examples](../../guides/recommendation-flow.md#retrieval).

When upgrading, add an explicit `LIMIT` to vector queries that relied on `DEFAULT_VECTOR_SEARCH_LIMIT`. Queries that omit the limit fail during planning.

| Sort expression | Metric | Optional top-level AND condition |
| --- | --- | --- |
| `inner_product(q.vec, d.vec) DESC` | IP, same scalar calculation as `ip` | `inner_product(q.vec, d.vec) >= q.min_score` |
| `cosine(q.vec, d.vec) DESC` | COSINE | `cosine(q.vec, d.vec) >= 0.8` |
| `l2(q.vec, d.vec) ASC` | L2 | `l2(q.vec, d.vec) <= 5` |
| `ip(q.vec, d.vec)` | Legacy index metric and ranking direction | Use an explicit metric for thresholds |

Use the same function and arguments for the threshold and the sort key. The threshold can be a numeric literal or a numeric request column. SQLRec drops hits below the similarity minimum or above the distance maximum. A `NULL` threshold produces no hits for that request.

Milvus filters candidates before Top K. Filters include comparisons, `IN`, `NOT IN`, `BETWEEN`, `LIKE`, boolean columns, `IS NULL`, `IS NOT NULL` and array membership. Use `array_contains(q.ids, d.id)` to include IDs or prefix it with `NOT` to exclude them. IDs can be integers or strings.

---

### Request parameters in text and vector lookups

SQLRec evaluates deterministic expressions that depend only on the request before pushing filters to the connector. This example skips the category filter for category ID 0 and the price filter for a NULL budget.

```sql
WHERE (q.category_id = 0 OR d.category_id = q.category_id)
  AND (q.budget IS NULL OR d.price <= q.budget + q.coupon)
  AND d.published >= q.now_ms - q.days * 86400000
```

The SQL defines the special values. This example treats an empty array or `NULL` as allowing all IDs. If you remove `q.ids IS NULL OR`, an empty array still allows all IDs and `NULL` matches none.

```sql
AND (q.ids IS NULL OR CARDINALITY(q.ids) = 0 OR array_contains(q.ids, d.id))
```

Operations on right-table fields require connector support. See each search function for its score threshold syntax.

### Text search functions {#text-search}

Use these functions in a text search join with an [OpenSearch table](../connectors/builtin-connectors.md#opensearch). Pass a string literal, a left column or a request expression such as `LOWER(TRIM(q.words))`, followed by one or more string columns from the right table.

| Call | Returns | Meaning |
| --- | --- | --- |
| `text_match(query, field, ...)` | BOOLEAN | Any term in any field |
| `text_match_all(query, field, ...)` | BOOLEAN | All terms in at least one field |
| `text_match_phrase(query, field, ...)` | BOOLEAN | A contiguous, ordered phrase in at least one field |
| `text_score(query, field, ...)` | DOUBLE | Score for the named field or the highest score across the named fields |

This example uses the `articles` table from the connector reference. It ranks articles by the better of the title and body scores, breaking ties by publication time.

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

If only the body matches, `title_score` is zero and `relevance` equals `body_score`. Returning multiple distinct scores requires OpenSearch support for `include_named_queries_score=true`.

- When using text search, put matches in `WHERE`. Each path through an `OR` needs a positive match. Blank or `NULL` search terms match nothing. You can add ranges, `IN`, `LIKE`, and array membership filters.
- `text_score` uses the match mode for the same search terms and fields. Planning fails if a field has no positive match or the mode is ambiguous.
- Add a minimum score as a top-level condition such as `AND text_score(q.words, d.title, d.body) >= 1.5`. A non-negative numeric request column such as `q.min_score` also works. A NULL threshold skips the request. If you also sort by score, use the same scoring expression in both places.
- Use `ORDER BY` with document fields, one `text_score` expression, or both. Each request gets its own top K results. Specify `LIMIT K` or `FETCH FIRST K ROWS ONLY` with a positive integer literal. Omit `OFFSET` or use `OFFSET 0`.

For a field-only lookup, keep `JOIN ... ON TRUE`, document-field sorting, and the limit. Omit the match and score functions. See how to [retrieve the latest articles by publication time](../../guides/recommendation-flow.md#retrieval).

---

### get

Variable retrieval function that gets the value of a variable from the execution context. Commonly used to reference variables set via the `SET` statement in SQL.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `key` | VARCHAR | Variable name |
| `defaultValue` | VARCHAR / INT / BIGINT / DOUBLE / BOOLEAN | Optional default when the variable is absent; also determines the return type |

For an existing variable, `get` returns a `VARCHAR` or converts the string to the type of the supplied default. For a missing variable, it returns `defaultValue` or `NULL` if no default was supplied. An empty string counts as a value.

An existing value that cannot be converted raises an error instead of using the default; integer overflow also raises an error. Boolean values accept only case-insensitive `true` and `false`. For floating-point defaults, use an explicit cast such as `CAST(0.5 AS DOUBLE)`.

::: warning Note
Since `get` is a SQL keyword, you need to wrap the function name with backticks when using it, written as `` `get` ``.
:::

**Usage Example**:

```sql
-- Set variable
SET 'user_id' = '12345';

-- Get variable value
SELECT `get`('user_id') AS user_id;

-- Use in expressions
SELECT `get`('user_id') || '_suffix' AS user_id_with_suffix;

-- The default determines the return type
SELECT `get`('limit_count', 50) AS limit_count; -- INT
SELECT `get`('timeout', CAST(1000 AS BIGINT)) AS timeout; -- BIGINT
SELECT `get`('weight', CAST(0.5 AS DOUBLE)) AS weight; -- DOUBLE
SELECT `get`('enabled', false) AS enabled; -- BOOLEAN
SELECT `get`('name', 'anonymous') AS name; -- VARCHAR

-- Type conversion
SELECT CAST(`get`('limit_count') AS INT) AS limit_count;

-- Get variable name from table and use it
CACHE TABLE var_names AS SELECT 'user_id' AS var_name;
SELECT `get`(var_name) AS var_value FROM var_names;
```

**Typical Use Cases**:
- Parameterized SQL queries
- Dynamic configuration passing
- Cross-statement variable sharing

To select a function dynamically, use `GET('callee', 'fallback')` as shown in [Writing a Recommendation Flow](../../guides/recommendation-flow.md#select-a-function-dynamically).

### http_post {#http-post}

`http_post(url, body [, headers])` sends a synchronous HTTP POST request. All arguments and the result are strings. The function sends the body as UTF-8 and returns the response text.

```sql
SELECT http_post(
    'http://sqlrec:30001/api/v1/demo_rec',
    '{"data":{"user_info":[{"user_id":1000001}]}}'
);

SELECT http_post(url, payload, '{"Content-Type":"text/plain","X-Source":"batch"}')
FROM requests;
```

- The default `Content-Type` is `application/json`. To add or override headers, pass a JSON object with string keys and values. Omit `headers` or pass SQL `NULL` to use the defaults.
- A `NULL` URL or body returns `NULL` without sending a request. Network errors, timeouts and non-2xx responses raise an exception. The function does not follow redirects. The overall call timeout is 30 seconds.
- Each evaluation sends a request. Task retries can repeat calls. Use trusted URLs and keep secrets out of SQL text.

For Spark SQL and Flink SQL, follow the [registration examples](./index.md#registration) with `com.sqlrec.udf.scalar.HttpPostFunction`.

### Remote model functions

All three functions take four required `VARCHAR` arguments and optional `options_json`:

| Function | Signature | Result |
|----------|-----------|--------|
| `llm_embed_text` | `(endpoint, api_key, model, text [, options_json])` | `ARRAY<DOUBLE>` |
| `llm_complete` | `(endpoint, api_key, model, prompt [, options_json])` | `VARCHAR` |
| `ark_embed_image` | `(endpoint, api_key, model, image [, options_json])` | `ARRAY<DOUBLE>` |

Pass the complete HTTP(S) endpoint; paths are never appended. Model names are passed through. A nonempty key is sent as `Authorization: Bearer ...`; an empty key supports unauthenticated compatible services. Inject secrets through the execution context and use `` `get`('llm_api_key') `` rather than SQL literals, which can appear in SQL logs, plans and metadata. UDF exceptions omit credentials, input and response bodies.

```sql
SELECT llm_embed_text(
    'https://api.openai.com/v1/embeddings',
    `get`('llm_api_key'), 'text-embedding-3-small', title,
    '{"request":{"dimensions":1024},"runtime":{"timeout_ms":10000}}'
) AS embedding FROM items;

SELECT llm_complete(
    'https://api.openai.com/v1/chat/completions',
    `get`('llm_api_key'), `get`('llm_model'), CONCAT('Summarize: ', content),
    '{"request":{"max_completion_tokens":128}}'
) AS summary FROM articles;

SELECT ark_embed_image(
    'https://ark.cn-beijing.volces.com/api/v3/embeddings/multimodal',
    `get`('ark_api_key'), 'doubao-embedding-vision-251215', image_url,
    '{"request":{"dimensions":1024},"runtime":{"timeout_ms":10000}}'
) AS embedding FROM items;
```

Omit `options_json` or pass `'{}'` or SQL `NULL` for defaults. To supply options, use a JSON object with two optional sections.

| Section | Behavior |
| --- | --- |
| `request` | The UDF forwards model parameters such as `dimensions`, `temperature` or `max_completion_tokens` in the HTTP body. The remote service determines which parameters and values it accepts. |
| `runtime` | Only `timeout_ms` is used locally. It must be an integer from 1 to 300000 and defaults to 30000. The timeout includes waiting for a concurrency slot and receiving the full response. |

The UDF ignores other top-level and runtime fields. The SQL argument sets `model`. For embeddings the UDF sets `input` and `encoding_format`. For completions it sets `messages`, `stream`, `n` and `store`. These values override matching keys in `request`. Keep credentials out of `request` because the service receives its contents.

Invalid options structure, invalid timeouts, HTTP failures, timeouts, malformed responses and interruptions raise exceptions. A SQL `NULL` input returns `NULL` without validating other arguments or making a request. Empty text embedding inputs are rejected.

Embedding requests force `encoding_format="float"`. Results are nonempty finite vectors returned as `List<Double>`, using the dimensions returned by the service. The UDF does not normalize them. OpenAI results use `data[0].embedding`; Ark results use `data.embedding`. The service validates the image URL or `data:image/...;base64,...` URI. The Ark function exposes single-image dense vectors only; video, mixed content, sparse and multi-vector outputs are outside this interface. Text vectors from a different model cannot be assumed to align with these image vectors.

Completions wrap the prompt in one user message and force `stream=false`, `n=1`, `store=false`. The result is `choices[0].message.content`. Refusals, content filtering and missing text are remote errors; a length-limited completion returns its partial text. Responses API, tools and conversation history are not supported.

Self-hosted `huggingface.transformers` services expose `/v1/chat/completions` and `/v1/embeddings` by default, directly usable as endpoints for the first two functions. `model` is the served alias, defaulting to the SQL Model name. No UDF changes or enable option are required. Chat requires the model's own template; embeddings retain native dimensions. See [Hugging Face OpenAI endpoints](../models/huggingface.md#openai-compatible-endpoints) for configuration and SQL examples.

Remote calls are synchronous per row, with no automatic retries or result cache. Each client allows up to 32 in-flight requests and uses a 2-second connection timeout; the runtime timeout also covers waiting for a slot. Re-execution or task recovery can repeat remote calls.

Check the [JAR loading instructions and Spark SQL example](./index.md#registration) before deploying these functions. In Flink SQL, register all three with the following statements.

```sql
CREATE FUNCTION llm_embed_text AS 'com.sqlrec.udf.scalar.LlmEmbedTextFunction';
CREATE FUNCTION llm_complete AS 'com.sqlrec.udf.scalar.LlmCompleteFunction';
CREATE FUNCTION ark_embed_image AS 'com.sqlrec.udf.scalar.ArkEmbedImageFunction';
```

Protocol references: [OpenAI Embeddings](https://developers.openai.com/api/reference/resources/embeddings/methods/create), [OpenAI Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create), [Ark multimodal embeddings](https://console.volcengine.com/ark/region:cn-beijing/docs/multimodal-vectorization-api).
