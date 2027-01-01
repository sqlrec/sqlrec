# Table Functions

SQLRec table functions are called with `CALL`. They accept one or more cached tables and return a new cached table, except for side-effect-only functions. Pass arguments in the documented order and wrap string arguments in single quotes.

## Function List

Only [`batch_call_service`](#batch-call-service) uses Flink SQL's `LATERAL TABLE`. All other functions on this page use SQLRec's `CALL` and cached tables. Spark SQL cannot register these table functions directly. See [Engine support](./index.md#engine-support).

| Scenario | Functions |
|----------|-----------|
| Result processing | [`dedup`](#dedup), [`shuffle`](#shuffle), [`add_col`](#add-col), [`truncate_table`](#truncate-table) |
| Diversity | [`window_diversify`](#window-diversify), [`dpp_diversity`](#dpp-diversity), [`rule_diversity`](#rule-diversity) |
| Conversion and merging | [`json_to_table`](#json-to-table), [`tag_to_vec`](#tag-to-vec), [`weighted_merge`](#weighted-merge) |
| External services | [`call_service`](#call-service), [`call_sqlrec_api`](#call-sqlrec-api), [`get_growthbook_features`](#get-growthbook-features) |
| Batch inference (Flink SQL only) | [`batch_call_service`](#batch-call-service) |
| Variables and observability | [`get_variables`](#get-variables), [`set_variables`](#set-variables), [`feature_coverage_metrics`](#feature-coverage-metrics) |
| Testing utility | [`sleep`](#sleep) |

Column-name arguments are case-insensitive. Numeric parameters use numeric literals or typed `GET` defaults, for example `GET('limit', 100)`.

### dedup

`dedup(input, column)` keeps the first row per key in input order. Null keys form one group. `dedup(input, dedupTable, col1 [, col2])` excludes keys found in another table and retains repeated input keys. Cross-table exclusion compares `TINYINT`, `SMALLINT`, `INT`, and `BIGINT` keys by their integer values.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `dedupTable` | CacheTable | Used only for cross-table exclusion; contains keys to exclude |
| `col1` | String | Input key column for deduplication or exclusion |
| `col2` | String | Optional column name in deduplication table; defaults to `col1` |

**Return Value**: Returns deduplicated `CacheTable` with same structure as input table.

**Usage Example**:

```sql
-- Keep the first row per item_id
CACHE TABLE unique_items AS CALL dedup(recall_item, 'item_id');

-- Get items already exposed to user
CACHE TABLE exposured_item AS
SELECT item_id
FROM user_info JOIN exposure_item ON user_id = user_info.id;

-- Exclude exposed items from recall results
CACHE TABLE dedup_recall AS
CALL dedup(recall_item, exposured_item, 'item_id');
```

---

### shuffle

Random shuffle function that randomly sorts records in the input table.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |

**Return Value**: Returns randomly sorted `CacheTable` with same structure and data as input table.

**Usage Example**:

```sql
-- Randomly shuffle recommendation results
CACHE TABLE shuffled_result AS
CALL shuffle(recall_item);

-- Take first N from shuffled results
CACHE TABLE random_top_n AS
SELECT * FROM shuffled_result LIMIT 10;
```

---

### window_diversify

Window diversification function that ensures adjacent records don't concentrate too much on a single category, achieving diversity in recommendation results.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `categoryColumnName` | String | Category column name, basis for diversification |
| `windowSize` | INT | Sliding window size |
| `maxCategoryNumInWindow` | INT | Maximum occurrences per category in window |
| `maxReturnRecord` | INT | Maximum return record count |

**Return Value**: Returns diversified `CacheTable` with same structure as input table.

**Usage Example**:

```sql
-- Category diversification: window size 3, each category appears at most once in window, return 10 records
CACHE TABLE diversify_result AS
CALL window_diversify(rec_item, 'category1', 3, 1, 10);
```

---

### add_col

Add column function that adds a new column to the input table with the same value for all rows.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `colName` | String | New column name |
| `value` | VARCHAR / INT / BIGINT / DOUBLE / BOOLEAN | New column value (same for all rows) |

**Return Value**: Returns `CacheTable` with new column added.

**Usage Example**:

```sql
-- Add a source identifier column
CACHE TABLE result_with_source AS
CALL add_col(recall_item, 'source', 'daily_rec');

-- Add timestamp column
CACHE TABLE result_with_time AS
CALL add_col(recall_item, 'rec_time', '2024-01-01');

-- Add numeric and Boolean columns
CALL add_col(recall_item, 'boost', 0.5);
CALL add_col(recall_item, 'is_fallback', false);
CALL add_col(recall_item, 'priority', 10);
```

**Notes**:
- New column name cannot duplicate existing column names
- The value type determines the new column type; quoted numbers remain `VARCHAR`

---

### call_service

Call a registered model service and append predictions to the input:

| Signature | Result |
| --- | --- |
| `CALL call_service(serviceName, input)` | Input columns plus model outputs |
| `CALL call_service(serviceName, user, item)` | Item columns plus model outputs |

In the two-table form, User must contain exactly one row. Same-named input fields prefer User, and Item fields follow item order. Empty Item input returns an empty result without an HTTP request. Connection and read/write timeouts default to 30 seconds each.

Declare the result schema with `LIKE`. For complete examples and the HTTP protocol, see [Call a Model Service](../../guides/model-lifecycle.md#call-a-model-service).

---

### batch_call_service

Batch model service call function used in Flink SQL to batch call deployed model services for inference. This function sends multiple rows of data in batches to a remote service and merges the returned results with the original data.

::: warning Note
This function can only be used in Flink SQL and does not support SQLRec's CACHE TABLE syntax.
:::

Invoke this function through `LATERAL TABLE`. It sends a JSON array whenever it collects `batchSize` rows and also sends the final partial batch. The service must return a JSON object whose array values map to input rows by position.

::: warning Batching and outer-row association
The function buffers inputs across calls. Flink associates every output in a batch with the current outer row that triggers emission, rather than each original outer row. Use only with bounded, append-only input and INNER `LATERAL TABLE`. Read all row fields from the maps returned by `r.*`, and pass any original fields to preserve as function arguments. Do not reference outer-row fields in the output or in filters applied after the function, and do not use LEFT LATERAL JOIN.

Filter the source in a subquery before invoking the function, for example `(SELECT * FROM ml_movies WHERE dt = '2024-01-01')`. Do not rely on the optimizer pushing a subsequent `WHERE dt = ...` below the function. This implementation retains batching efficiency; it does not fix general lateral row association.

The final partial batch is sent in `finish()`. An unbounded stream does not flush a partial batch when input becomes idle; checkpoints should not be relied on to flush it either.
:::

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `serviceUrl` | String | URL address of the model service |
| `batchSize` | Integer | Batch size, number of rows sent per request |
| `input` | `ROW<field_name TYPE, ...>` | One model input. The ROW field names become keys in the request JSON |
| `fieldName, value, ...` | Alternating strings and SQL expressions | At least one pair. Each field name becomes a key in the request JSON, and the expression supplies its value |

For `input`, pass an existing `ROW` column or use `CAST(ROW(...) AS ROW<field_name TYPE, ...>)` inline or in a subquery. An expression such as `ROW(movie_id, title)` gets field names from Flink, such as `EXPR$0` and `EXPR$1`. The request uses these names as JSON keys. Declare the `ROW` field names explicitly when the model expects specific keys.

Nested `ROW` values and date and time types are currently unsupported. Flatten nested features and convert date and time values to strings or numbers in SQL before passing them to the function.

**Result columns**

| Field Name | Type | Description |
|------------|------|-------------|
| `long_map` | MAP&lt;STRING, BIGINT&gt; | Map of long integer fields |
| `double_map` | MAP&lt;STRING, DOUBLE&gt; | Map of double precision floating-point fields |
| `string_map` | MAP&lt;STRING, STRING&gt; | Map of string fields |
| `long_array_map` | MAP&lt;STRING, ARRAY&lt;BIGINT&gt;&gt; | Map of long integer array fields |
| `double_array_map` | MAP&lt;STRING, ARRAY&lt;DOUBLE&gt;&gt; | Map of double precision floating-point array fields |
| `string_array_map` | MAP&lt;STRING, ARRAY&lt;STRING&gt;&gt; | Map of string array fields |

**Usage examples**

Register the function once, then choose either form below.

```sql
CREATE TEMPORARY FUNCTION batch_call_service AS 'com.sqlrec.udf.udtf.BatchCallServiceUDTF';
```

**Pass field names and values**

```sql
INSERT INTO item_embedding
SELECT
    r.long_map['movie_id'] AS id,
    r.string_map['title'] AS title,
    r.string_array_map['genres'] AS genres,
    r.double_array_map['item_tower_emb'] AS embedding
FROM (
    SELECT movie_id, title, genres
    FROM ml_movies
    WHERE dt = '2024-01-01'
) AS m,
LATERAL TABLE(batch_call_service(
    'http://test-recall-service-item.sqlrec.svc.cluster.local:80/predict',
    128,
    'movie_id', m.movie_id,
    'title', m.title,
    'genres', m.genres,
    'genre_count', CAST(CARDINALITY(m.genres) AS FLOAT)
)) AS r;
```

**Pass a named `ROW`**

```sql
INSERT INTO item_embedding
SELECT
    r.long_map['movie_id'] AS id,
    r.string_map['title'] AS title,
    r.string_array_map['genres'] AS genres,
    r.double_array_map['item_tower_emb'] AS embedding
FROM (
    SELECT CAST(ROW(movie_id, title, genres, CAST(CARDINALITY(genres) AS FLOAT)) AS
                ROW<movie_id BIGINT, title STRING, genres ARRAY<STRING>, genre_count FLOAT>) AS features
    FROM ml_movies
    WHERE dt = '2024-01-01'
) AS m,
LATERAL TABLE(batch_call_service(
    'http://test-recall-service-item.sqlrec.svc.cluster.local:80/predict',
    128,
    m.features
)) AS r;
```

**Request Format**:

JSON format sent to the model service is an array of objects:

```json
[
  {"movie_id": 1, "title": "Toy Story", "genres": ["Animation", "Comedy"], "genre_count": 2.0},
  {"movie_id": 2, "title": "Jumanji", "genres": ["Adventure", "Children"], "genre_count": 2.0}
]
```

**Response Format**:

Model service should return a JSON object where each field's value is an array with the same length as the request data rows:

```json
{
  "item_tower_emb": [[0.1, 0.2], [0.3, 0.4]],
  "score": [0.95, 0.87]
}
```

Every returned column must be an array with one entry per input row, including in the trailing batch. A scalar or incorrect row count fails the batch before any rows are emitted. Services must preserve request row order.

**Notes**:
- This function can only be used in Flink SQL and requires the `LATERAL TABLE` syntax
- `batchSize` should be adjusted based on model service performance and network latency, typically set to 64-256
- Model service needs to support POST requests, receiving JSON arrays and returning JSON objects
- Array fields in the results are automatically matched to input data by row index

---

### dpp_diversity

DPP (Determinantal Point Process) diversification combines item embeddings and relevance scores to diversify recommendation results.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `embeddingColumnName` | String | Embedding column name, used to compute item similarity |
| `scoreColumnName` | String | Relevance score column name, used to measure item quality |
| `theta` | DOUBLE | Relevance-diversity trade-off parameter, range [0, 1). Closer to 1 favors relevance, closer to 0 favors diversity |
| `maxLength` | INT | Maximum number of records to return |

**Return Value**: Returns diversified `CacheTable` with same structure as input table.

**Usage Example**:

```sql
-- DPP diversity: theta=0.5 balances relevance and diversity, return 20 records
CACHE TABLE dpp_result AS
CALL dpp_diversity(rec_item, 'item_embedding', 'score', 0.5, 20);
```

**Notes**:
- `theta` must be in the range [0, 1)
- `maxLength` must be a positive integer
- All vectors in the embedding column must have the same dimension
- Rows with NULL scores or embeddings are automatically skipped

---

### rule_diversity

Reorders recommendation results with user-defined window rules. Use it to constrain several attributes, such as category and brand, at the same time.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `targetTable` | CacheTable | Target table to be diversified |
| `ruleTable` | CacheTable | Rule table defining diversity constraints |
| `maxReturn` | INT | Maximum number of records to return |

**Rule Table Fields**:

| Field Name | Type | Description |
|------------|------|-------------|
| `window_size` | Integer | Window size |
| `window_start` | Integer | Window start position (1-based) |
| `window_num` | Integer | Number of sliding windows (1 = no sliding) |
| `diversity_column` | String | Column name in target table for diversification. Each distinct array value counts once per item. |
| `diversity_value` | String | Value to match (empty/null = constraint applies to each distinct value) |
| `op` | String | Comparison operator (`>`, `>=`, `=`, `<`, `<=`). Unknown operators raise an error. |
| `diversity_num` | Integer | Constraint threshold |
| `weight` | Double | Rule weight, higher weight = higher priority |

**Return Value**: Returns diversified `CacheTable` with same structure as target table.

**Usage Example**:

```sql
-- Create rule table
CACHE TABLE diversity_rules AS
SELECT
    5 AS window_size,
    1 AS window_start,
    1 AS window_num,
    'category' AS diversity_column,
    '' AS diversity_value,
    '<' AS op,
    2 AS diversity_num,
    1.0 AS weight
UNION ALL
SELECT
    3, 1, 1, 'brand', 'Nike', '=', 1, 2.0;

-- Rule-based diversification, return 20 records
CACHE TABLE rule_diversify_result AS
CALL rule_diversity(rec_item, diversity_rules, 20);
```

**Notes**:
- Rule table must contain all required fields
- `diversity_column` must exist in the target table
- When `diversity_value` is empty, the constraint applies to each distinct attribute value in the window
- The diversity column in the target table can be a single value or a list

---

### json_to_table

JSON to table function that converts a JSON string into a CacheTable.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `jsonString` | String | JSON string, supports JSON object or JSON array |

**Return Value**: Returns converted `CacheTable` with column names and types automatically inferred from JSON content.

**Usage Example**:

```sql
-- Convert JSON array to table
CACHE TABLE json_result AS
CALL json_to_table('[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]');

-- Convert single JSON object to table
CACHE TABLE single_obj AS
CALL json_to_table('{"id": 1, "name": "Alice", "score": 95.5}');
```

**Notes**:
- JSON string cannot be empty
- Must be in JSON object or JSON array format
- Integer literals within the BIGINT range infer `BIGINT`. A column containing fractional, exponent-form, or out-of-range numbers uses `DOUBLE`, which may lose precision for large integers
- Nested objects in arrays are stored as JSON strings in `VARCHAR` type
- Array types automatically infer element types (`ARRAY<BIGINT>`, `ARRAY<DOUBLE>`, `ARRAY<BOOLEAN>`, `ARRAY<VARCHAR>`), with the same rules for numeric elements

---

### tag_to_vec

Tag to vector function that converts a tag column to a Multi-Hot vector representation.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `tagColName` | String | Tag column name, can be a single value or a list |
| `outputColName` | String | Output vector column name |

**Return Value**: Returns `CacheTable` with the vector column added, new column type is `ARRAY<FLOAT>`.

**Usage Example**:

```sql
-- Convert user tags to Multi-Hot vectors
CACHE TABLE user_with_vec AS
CALL tag_to_vec(user_info, 'tags', 'tag_vector');

-- Convert item categories to vectors
CACHE TABLE item_with_vec AS
CALL tag_to_vec(item_info, 'categories', 'category_vector');
```

**Notes**:
- Tag column can be a single value (string) or a list (`ARRAY<STRING>`)
- Output column name cannot duplicate existing column names
- Vector dimension depends on the total number of unique tags across all rows

---

### weighted_merge

Weighted merge function that merges multiple tables into one based on specified weights, with deduplication by primary key.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `primaryKey` | String | Primary key column name for deduplication |
| `weights` | String | Weights for each table, comma-separated, e.g. `"2,1,1"` |
| `limit` | INT | Maximum number of records to return |
| `tables` | CacheTable... | One or more input tables with matching column names, order, and types |

**Return Value**: Returns merged `CacheTable` with same structure as input tables.

**Usage Example**:

```sql
-- Merge three recall channels with weights 2:1:1, return 100 records
CACHE TABLE merged_recall AS
CALL weighted_merge('item_id', '2,1,1', 100, recall_channel_a, recall_channel_b, recall_channel_c);

-- Merge two recall channels with weights 3:2, return 50 records
CACHE TABLE merged_result AS
CALL weighted_merge('item_id', '3,2', 50, recall_a, recall_b);
```

**Notes**:
- Corresponding columns can differ in nullability. An output column allows `NULL` if any input column allows `NULL`.
- An empty `primaryKey` disables deduplication; when specified, rows are deduplicated by that column's string value
- Number of weights must match the number of tables
- Weights and limit must be positive integers
- Primary key column must exist in all tables
- In a SQL function with `IGNORE_UNION_EXCEPTION=true`, a failed input can be treated as an empty table when it is consumed only by UNION or `weighted_merge`; the remaining inputs continue merging. This fallback does not apply when `GET()` selects `weighted_merge` dynamically

---

### call_sqlrec_api

Remote SQLRec API call function. Invokes an API published on a remote SQLRec instance (i.e. a SQL function exposed via `CREATE API`) and converts the returned result into a `CacheTable`. Useful for cross-cluster / cross-instance calls to other SQLRec services.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `url` | String | Remote SQLRec API URL, e.g. `http://host:port/api/v1/function_name` |
| `tables` | CacheTable... | One or more input tables; the table name is used as the input placeholder for the remote function |

**Return Value**

Returns a `CacheTable` containing the remote function's result. You must use `LIKE` to specify the return schema. The template must declare the names and types of the required columns.

**Usage Example**:

```sql
CACHE TABLE user_info AS
SELECT CAST(1000001 AS BIGINT) AS user_id;

CACHE TABLE output_template AS
SELECT CAST(NULL AS BIGINT) AS item_id,
       CAST(NULL AS DOUBLE) AS score
LIMIT 0;

CACHE TABLE remote_rec AS
CALL call_sqlrec_api(
    'http://remote-sqlrec:30001/api/v1/recommend',
    user_info
) LIKE output_template;

SELECT * FROM remote_rec;
```

**Notes**:
- `url` must not be empty and must point to a valid SQLRec API endpoint
- At least one input table is required, and each input table must have a name
- A successful `data: []` response produces a zero-row table with the `LIKE` schema. HTTP errors, a missing `data` field, and errors reported alongside an empty result raise exceptions
- The input table name must match the input table placeholder in the remote function definition
- This example assumes an input named `user_info` and outputs `item_id BIGINT, score DOUBLE`; adjust both to the remote contract
- `LIKE` supplies the return schema at compile time and keeps the remote API call in the execution phase. The template determines column types even when all values are `NULL` or empty arrays
- The function API represents SQL `NULL` values as JSON `null` in response `data` rows

---

### truncate_table

Table truncation function that extracts rows within a specified range from the input table.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table |
| `start` | INT | Starting row index (0-based, inclusive) |
| `end` | INT | Ending row index (exclusive) |

The two-argument form `truncate_table(input, limit)` returns the first `limit` rows.

**Return Value**: Returns truncated `CacheTable` with same structure as input table.

**Usage Example**:

```sql
-- Get records from row 10 to 20
CACHE TABLE partial_result AS
CALL truncate_table(recall_item, 10, 20);

-- Get first 100 records
CACHE TABLE top_100 AS
CALL truncate_table(recall_item, 100);
```

**Notes**:
- `start` and `end` must be integers
- `start` and `end` must be non-negative
- `start` must be less than or equal to `end`
- Truncation range is left-closed, right-open interval `[start, end)`

---

### get_variables

Get variables function that retrieves all variables from the execution context and returns a table containing key-value pairs.

**Return Value**: Returns a 2-column `CacheTable` with column names `key` and `value`, both of type `VARCHAR`.

**Usage Example**:

```sql
-- Set some variables
SET 'user_id' = '12345';
SET 'limit' = '100';

-- Get all variables
CACHE TABLE all_vars AS
CALL get_variables();

-- View variables
SELECT * FROM all_vars;
```

---

### set_variables

Set variables function that reads key-value pairs from a table and sets them in the execution context.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `input` | CacheTable | Input table, must have exactly 2 columns, both of string type |

**Return Value**: Returns the input table itself.

**Usage Example**:

```sql
-- Create variable table
CACHE TABLE var_table AS
SELECT 'user_id' AS `key`, '12345' AS `value`
UNION ALL
SELECT 'limit', '100';

-- Set variables
CALL set_variables(var_table);

-- Use the set variables
SELECT `get`('user_id') AS user_id;
```

**Notes**:
- Input table must have exactly 2 columns
- Both columns must be string type (VARCHAR or CHAR)
- First column is variable name, second column is variable value
- If variable value is NULL, the variable will be deleted

---

### feature_coverage_metrics

Feature coverage metrics function that calculates feature coverage for each field in tables and reports metrics.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `metricGroup` | String | Group label within the fixed feature metric families |
| `tables` | CacheTable... | One or more input tables |

**Return Value**: No return value.

**Usage Example**:

```sql
-- Calculate and report feature coverage
CALL feature_coverage_metrics('feature.coverage', user_features, item_features);

-- Calculate coverage for a single table
CALL feature_coverage_metrics('user.feature.coverage', user_info);
```

**Notes**:
- Non-missing and observed samples increment `sqlrec_feature_non_missing_total` and `sqlrec_feature_observed_total`, grouped by table/field/group for sample-weighted coverage.
- Empty tables increment `sqlrec_feature_empty_batches_total`. The group must be nonempty; arbitrary metric names are not created.

---

### get_growthbook_features

When GrowthBook assigns a user to an experiment variation, this function stores the assigned value in an execution variable named after the feature key and returns an assignment record. If GrowthBook returns only the feature default, the function leaves the variable unchanged and returns no record for that feature. See [A/B Testing with GrowthBook](../../guides/ab-testing.md) for a complete example.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `apiHost` | String | GrowthBook API host URL |
| `clientKey` | String | GrowthBook client key |
| `usertable` | CacheTable | Exactly one row of user data. Column names correspond to GrowthBook user attributes. |
| `featureKeys` | String... | One or more feature key names |

**Return Value**: Returns a `CacheTable` containing experiment tracking data with the following fields:

| Field Name | Type | Description |
|------------|------|-------------|
| `experiment_id` | VARCHAR | Experiment identifier |
| `variation_id` | VARCHAR | Zero-based variation index returned as a string |
| `user_id` | VARCHAR | Value of the user attribute used for assignment, such as `id` |

**Usage Example**:

```sql
CACHE TABLE gb_output AS
SELECT CAST(NULL AS VARCHAR) AS experiment_id,
       CAST(NULL AS VARCHAR) AS variation_id,
       CAST(NULL AS VARCHAR) AS user_id
LIMIT 0;

-- Get GrowthBook features and set variables
CACHE TABLE gb_tracking AS
CALL get_growthbook_features(
    'https://cdn.growthbook.io',
    'sdk-abc123',
    user_info,
    'new_recommendation_algo',
    'ui_theme'
) LIKE gb_output;

-- Use the set experiment variables
SELECT `get`('new_recommendation_algo') AS algo;
```

For an end-to-end check, see the [GrowthBook benchmark README](https://github.com/sqlrec/sqlrec/blob/master/benchmark/growthbook/README.md). The benchmark requires a running Kubernetes cluster and SQLRec server.

**Notes**:
- `apiHost` and `clientKey` cannot be empty
- `usertable` cannot be null
- At least one `featureKey` must be specified
- An exception will be thrown if GrowthBookClient initialization fails
- The same client instance is reused for the same `apiHost` and `clientKey` combination
- Use `LIKE gb_output` to declare the result schema without accessing GrowthBook before execution

---

### sleep

Sleep function that causes the current thread to sleep for a specified number of milliseconds. Mainly used for testing, rate limiting, or simulating latency scenarios.

**Parameters**:

| Parameter | Type | Description |
|-----------|------|-------------|
| `millis` | BIGINT | Non-negative sleep duration in milliseconds |

**Return Value**: No return value.

**Usage Example**:

```sql
-- Sleep for 1000 milliseconds (1 second)
CALL sleep(1000);

-- Sleep for 500 milliseconds
CALL sleep(500);
```

**Notes**:
- `millis` must be a BIGINT value
- Sleep duration must be non-negative
- This function only has side effects and no return value

---
