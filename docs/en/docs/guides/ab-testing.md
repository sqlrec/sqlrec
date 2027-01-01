# A/B Testing with GrowthBook

How do you know if a new recommendation strategy works? Holidays and promotions can skew a before-and-after comparison. An A/B test randomly splits users into two groups so you can run the current and new strategies side by side. Compare click-through rates, conversion rates, or other metrics over the same period to decide whether to roll out the change to everyone.

[GrowthBook](https://docs.growthbook.io/overview) is an open-source A/B testing platform. You configure the traffic split and experiment parameters in GrowthBook. SQLRec uses the user ID to determine the assignment and apply the corresponding strategy.

Does boosting a new item's score by 10% improve the click-through rate (CTR) of the first item on the home page? Both groups start with the same two candidates. The existing item scores 90 points and the new item scores 85. SQLRec multiplies only the new item's score by the dynamic parameter `new_item_boost`.

| Group | `new_item_boost` | Existing item score | New item score | Top item |
| --- | --- | --- | --- | --- |
| A (control) | `1.0` | 90 | 85 × 1.0 = 85 | Existing item `old` |
| B (treatment) | `1.1` | 90 | 85 × 1.1 = 93.5 | New item `new` |

## 1. Configure the Experiment in GrowthBook

1. Create a string [feature](https://docs.growthbook.io/features/basics) with the key `new_item_boost` and default value `1.0`.
2. Add an [A/B experiment rule](https://docs.growthbook.io/experiments). Set the experiment key to `new_item_test` and assign users by the `id` attribute. Include all users in the test environment and split traffic evenly. Set the feature value to `1.0` for A and `1.1` for B.
3. Enable the feature in the test environment, publish the rule, and start the experiment.
4. Under **SDK Connections**, create or select a Java SDK connection for the same project and environment with payload encryption disabled. Copy the API Host and Client Key.

## 2. Log Assignments for Multiple Experiments in One Kafka Table

`ab_tracking` stores assignments. GrowthBook manages experiment parameters. If a request matches multiple experiments, each experiment gets one row with the same `req_id`.

Skip this section if you only want to check the ranking. To log assignments, create the Kafka topic `ab_tracking`, replace `kafka:9092` with a broker address that SQLRec can reach, and run the following SQL in the [SQLRec CLI](./clients.md#local-cli).

```sql
CREATE TABLE ab_tracking (
  req_id STRING,
  user_id STRING,
  experiment_id STRING,
  variation_id STRING,
  req_time BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'ab_tracking',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

CREATE OR REPLACE SQL FUNCTION save_ab_tracking;
DEFINE INPUT TABLE request_meta(req_id STRING, user_id STRING, req_time BIGINT);
DEFINE INPUT TABLE tracking(experiment_id STRING, variation_id STRING, user_id STRING);

INSERT INTO ab_tracking
SELECT DISTINCT r.req_id, t.user_id, t.experiment_id, t.variation_id, r.req_time
FROM request_meta r JOIN tracking t ON r.user_id = t.user_id;

RETURN;
```

## 3. Read the Dynamic Parameter and Boost New Items

Replace `https://cdn.growthbook.io` and `sdk-example` with your API Host and Client Key. The example includes both items, so you can run it without an external item table.

- [`get_growthbook_features`](../reference/udf/table-functions.md#get-growthbook-features) returns the assignment in `tracking` and stores the boost factor in `new_item_boost`, a variable named after the feature key.
- [`CALL ... ASYNC`](./recommendation-flow.md#asynchronous-calls) writes assignments to Kafka in the background.
- `` `get` `` reads the boost factor as a floating-point number. For users outside the experiment, it uses the SQL default of `1.0`.

```sql
CREATE OR REPLACE SQL FUNCTION ab_rank;
DEFINE INPUT TABLE user_info(id STRING);

-- Define the schema for experiment assignments.
CACHE TABLE tracking_schema AS
SELECT CAST(NULL AS VARCHAR) AS experiment_id,
       CAST(NULL AS VARCHAR) AS variation_id,
       CAST(NULL AS VARCHAR) AS user_id
LIMIT 0;

CACHE TABLE tracking AS
CALL get_growthbook_features(
  'https://cdn.growthbook.io', 'sdk-example', user_info, 'new_item_boost'
) LIKE tracking_schema;

-- Use the same request ID in the assignment log and the recommendation.
CACHE TABLE request_meta AS
SELECT uuid() AS req_id, id AS user_id, CAST(CURRENT_TIMESTAMP AS BIGINT) AS req_time
FROM user_info;

-- Remove the next line if you skipped Kafka setup.
CALL save_ab_tracking(request_meta, tracking) ASYNC;

-- Match only the new-item experiment and keep users who have no assignment.
CACHE TABLE settings AS
SELECT r.req_id, r.user_id, t.experiment_id, t.variation_id,
       `get`('new_item_boost', CAST(1.0 AS DOUBLE)) AS boost
FROM request_meta r LEFT JOIN tracking t
  ON r.user_id = t.user_id AND t.experiment_id = 'new_item_test';

CACHE TABLE candidates AS
SELECT 'old' AS item_id, 90 AS base_score, false AS is_new
UNION ALL
SELECT 'new' AS item_id, 85 AS base_score, true AS is_new;

-- Boost only new items and return the top-ranked item.
RETURN SELECT req_id, user_id, experiment_id, variation_id, boost, item_id,
              CASE WHEN is_new THEN ROUND(base_score * boost, 2)
                   ELSE base_score END AS score
FROM candidates JOIN settings ON TRUE
ORDER BY score DESC
LIMIT 1;
```

To evaluate multiple experiments, pass additional feature keys after `user_info`. The `tracking` table contains all matching assignments. The `settings` table selects only the new-item experiment.

## 4. Verify Assignments and Recommendations

Call the function in the same session. The user table must contain exactly one row. Its `id` column matches the GrowthBook assignment attribute.

```sql
CACHE TABLE test_user AS SELECT '1001' AS id;
CALL ab_rank(test_user);
```

With the experiment settings unchanged, repeated calls for the same user should return the same assignment and a different `req_id` each time. Try a few user IDs and compare the results with the table below.

| Group | `experiment_id` | `variation_id` | `boost` | `item_id` | `score` |
| --- | --- | --- | --- | --- | --- |
| A | `new_item_test` | `0` | 1.0 | `old` | 90 |
| B | `new_item_test` | `1` | 1.1 | `new` | 93.5 |
| Outside the experiment | `NULL` | `NULL` | 1.0 | `old` | 90 |

**Check `variation_id` to distinguish group A from users outside the experiment.** Both have a `boost` of `1.0`. Without an assignment, SQLRec uses the fallback in `` `get` `` because the feature default does not set the variable.

Only requests with an assignment produce Kafka records. Once the asynchronous write completes, check that the `req_id` and assignment in `ab_tracking` match the SQL result.

If no users receive an assignment, check that the experiment is running, the SDK connection points to the correct environment, and the user table column matches the assignment attribute.

## 5. Compare Click-Through Rates in GrowthBook

Users may leave before they see a recommendation. Use actual impressions of the first item as the denominator for CTR.

### Prepare Impressions, Clicks, and Assignments

1. Log an impression when the first item appears and a click when the user clicks it. Include `req_id`, `user_id`, `item_id`, the event type, and the event time in both events.
2. In your warehouse, deduplicate impressions and clicks separately by `req_id` and `item_id`. Match clicks to impressions, keeping one row per impression. Set `clicked` to `1` for a match and `0` otherwise.
3. Load messages from the `ab_tracking` Kafka topic into your warehouse. Filter for `experiment_id = 'new_item_test'` and join to impressions on `req_id` and `user_id`. Keep only impressions with a matching assignment and use the impression time as `timestamp`.

### Connect Your Warehouse and Define the Metric

1. Connect your warehouse under [Data Sources](https://docs.growthbook.io/app/datasources). Configure an Experiment Assignment Query that returns `user_id`, `timestamp`, `experiment_id`, and `variation_id` from the joined data.
2. Create a [Fact Table](https://docs.growthbook.io/app/metrics) from the same data with `user_id`, `timestamp`, and `clicked`. Create a Ratio metric named **First Item CTR** with `SUM(clicked)` as the numerator and `COUNT(*)` as the denominator.
3. In `new_item_test`, select the assignment query, choose `user_id` as the identifier, and set **First Item CTR** as the goal metric. Refresh the results to compare the two groups.

## 6. Advanced Usage

### Switch Functions Dynamically

To compare recall, ranking, or diversification strategies, have GrowthBook return a function name so SQLRec can [select a function dynamically](./recommendation-flow.md#select-a-function-dynamically). This example compares rule-based ranking with model-based ranking.

1. Define `rank_v1` for rule-based ranking and `rank_v2` for model-based ranking. Both functions must accept `settings` and `candidates`, return the same fields and types, and preserve `req_id`.
2. Create a string feature named `rank_fun` in GrowthBook. Set its value to `rank_v1` for A and `rank_v2` for B.
3. In `ab_rank`, change the last argument of `get_growthbook_features` to `'rank_fun'`. Update the experiment key in `settings` and remove the `boost` column. Replace the final `RETURN SELECT` with the following statement.

```sql
RETURN CALL GET('rank_fun', 'rank_v1')(settings, candidates)
LIKE FUNCTION 'rank_v1';
```

Users outside the experiment get `rank_v1` by default. `LIKE FUNCTION 'rank_v1'` declares the result schema for both groups.

### Layered Experiments

Give deduplication, recall, ranking, and diversification their own traffic layers to run experiments in parallel with the same users. In GrowthBook, create a separate [namespace](https://docs.growthbook.io/experiments) for each layer.

- **Within a layer**, use `id` as the assignment attribute for all experiments and allocate non-overlapping traffic ranges. Each user can enter at most one experiment in that layer.
- **Across layers**, each layer allocates traffic independently. Each experiment uses a distinct [seed](https://docs.growthbook.io/faq) to assign users to A or B. A user can be in group A for recall and group B for ranking at the same time.

For example, pass both `'recall_fun'` and `'rank_fun'` to `get_growthbook_features` so SQLRec can select the recall and ranking functions independently.

### Calculate and Interpret P-Values and Confidence Intervals

1. Before starting the experiment, select the [Frequentist statistics engine](https://docs.growthbook.io/statistics/overview) in your GrowthBook organization or project settings. Decide on a sample size and duration. This example uses a two-sided test with a significance level of `0.05`.
2. Compare **First Item CTR** using group A as the baseline. Keep `user_id` in the impression data so GrowthBook can aggregate impressions and clicks by user and [calculate p-values and confidence intervals](https://docs.growthbook.io/statistics/details).
3. Once you reach the planned sample size and duration, check **First Item CTR** on the [Results](https://docs.growthbook.io/app/experiment-results) tab. For a fixed-sample test, avoid stopping early when the p-value first drops below `0.05`.

Suppose the new-item experiment shows a CTR of 8.0% for A and 8.4% for B.

| Metric | Example result | Interpretation |
| --- | --- | --- |
| Relative lift | +5% | CTR rose by 0.4 percentage points. The relative lift is (8.4% − 8.0%) ÷ 8.0% = 5%. |
| P-value | 0.014 | If the groups had the same underlying CTR, the probability of observing a difference at least this extreme would be about 1.4%. The result is significant at the 0.05 level. |
| 95% confidence interval for relative lift | +1% to +9% | The entire interval is above zero, supporting an improvement for B. The size of the improvement remains uncertain. |

A p-value of `0.05` or higher means there is insufficient evidence of a difference at the chosen threshold. It does not establish that the strategies perform equally well.
