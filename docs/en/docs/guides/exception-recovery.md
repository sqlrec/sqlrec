# Timeouts, Fallbacks, and Error Recovery

Choose a recovery strategy according to whether the application accepts fallback or partial results:

| Goal | Option | Default |
| --- | --- | --- |
| Use a fallback when the primary path fails | `IF TIMEIN ... ELSE ...` | Explicit SQL |
| Reduce or disable text and vector searches per table | `RECALL_RATIO.<table>` | `1` |
| Continue merging when a recall source fails | `IGNORE_UNION_EXCEPTION` | `true` |
| Continue after an external Join lookup failure | `IGNORE_JOIN_QUERY_EXCEPTION` | `true` |
| Keep successful partitions | `IGNORE_PARTITION_EXCEPTION` | `false` |

Ignore options affect result completeness. Disable the corresponding option for required data sources so failures stop the request.

## Fallback for Timeout or Exception: `IF TIMEIN`

```sql
IF TIMEIN (SELECT 100) THEN (
  CACHE TABLE result_table AS CALL online_rank(items)
) ELSE (
  CACHE TABLE result_table AS SELECT * FROM items
);
```

`100` is the THEN time budget in milliseconds:

- A successful result within the budget uses THEN.
- A timeout or execution failure uses ELSE, including errors and interruptions during execution.
- A non-positive budget skips THEN and uses ELSE directly.
- SQLRec skips ELSE if the request is cancelled or the entire IF statement times out.

Both branches must write the same cached table with compatible schemas, or both must use `RETURN`. A late or failed THEN result cannot overwrite the fallback. See [IF syntax](../reference/sql.md#if).

Read a dynamic budget from request variables:

```sql
IF TIMEIN (SELECT CAST(`get`('rank_timeout_ms', '80') AS BIGINT)) THEN (
  CACHE TABLE result_table AS CALL online_rank(items)
) ELSE (
  CACHE TABLE result_table AS SELECT * FROM items
);
```

Ordinary `IF` selects a branch; it does not run ELSE after a THEN failure. `TIMEIN <= 0` selects the fallback immediately, whereas `NODE_EXEC_TIMEOUT <= 0` disables the node timeout.

## Adjust Recall per Table

Use SQL `SET` or [API `params`](./api.md#pass-execution-parameters) to set the fraction of the original `LIMIT` to keep. Use the table's original name for the default database and `database.table` for other databases.

```sql
SET 'RECALL_RATIO.item_text' = '0.5';
SET 'RECALL_RATIO.shop.item_vector' = '0';
```

With `LIMIT 101`, the text search now returns at most 50 results per input row. The vector join returns an empty result without sending a search request to `shop.item_vector`. Primary-key lookups, scans, and writes are unaffected.

The valid range is `[0, 1]`. For a positive ratio, SQLRec multiplies the original `LIMIT` by the ratio and rounds down, with a minimum limit of 1. Set the ratio to `1` or omit it to keep the original `LIMIT`.

Each join reads the setting once when execution starts. SQLRec does not read this setting from environment variables. If the value is malformed, outside the valid range, `NaN`, or infinite, SQLRec logs a warning and continues with the original `LIMIT`.

## Continue Merging Recall Sources: `IGNORE_UNION_EXCEPTION`

```sql
SET 'IGNORE_UNION_EXCEPTION' = 'true';

CACHE TABLE recall_a AS CALL itemcf_recall(user_info);
CACHE TABLE recall_b AS CALL hot_recall(user_info);
CACHE TABLE all_recall AS
SELECT * FROM recall_a
UNION ALL
SELECT * FROM recall_b;
```

In this example, if `recall_a` fails, SQLRec still returns the rows from `recall_b`. It skips cache statements that depend on the failed result. A successful empty result does not cause a skip.

Recovery applies to cached results used only for a simple UNION or a static `weighted_merge` call. This includes function results, repeated `CACHE TABLE` writes, and tables cached by `IF`. If the primary branch of `IF TIMEIN` fails, SQLRec tries ELSE before treating the result as empty.

**When automatic recovery does not apply**

- The result is needed outside the merge, for example as a direct return value or to evaluate an IF condition or TIMEIN duration.
- Any branch of the UNION contains a join, aggregate, or other complex operation. To enable recovery, perform that work in a separate `CACHE TABLE` statement before the UNION.
- The same table is written multiple times and at least one write appends data, as with INSERT.
- The request was cancelled.

Set `IGNORE_UNION_EXCEPTION=false` for required recall results, or use `IF TIMEIN` to define an explicit fallback.

## Continue After an External Join Lookup Failure: `IGNORE_JOIN_QUERY_EXCEPTION`

```sql
SET 'IGNORE_JOIN_QUERY_EXCEPTION' = 'true';

CACHE TABLE enriched AS
SELECT u.user_id, i.item_id, i.category
FROM users u
LEFT JOIN item_features i ON u.item_id = i.item_id;
```

| Lookup | Recovery |
| --- | --- |
| Primary-key KV Join | Use unexpired cached rows for the requested keys; missing keys produce no match, without individual backend retries |
| Non-primary-key KV Join | Skip the failed key and continue other lookups |
| Text or vector search join | Return zero hits for the request whose backend query failed and continue with other requests |

A KV LEFT JOIN retains unmatched left rows with NULLs on the right. Set `IGNORE_JOIN_QUERY_EXCEPTION=false` to fail the statement on an external lookup error.

This option applies to external lookup failures. SQL, schema, and input errors still propagate, along with cancellation, interruption, and execution timeouts.

## Keep Successful Partitions: `IGNORE_PARTITION_EXCEPTION`

```sql
SET 'IGNORE_PARTITION_EXCEPTION' = 'true';

CACHE TABLE ranked AS
CALL rank_partition(items)
PARTITION BY items SIZE GET('partition_size', 100);
```

By default, the call fails if any partition fails. With this option enabled, if some partitions fail or time out, the call may return only the results from successful partitions. The call still fails if all partitions fail. Enable this option only when partial results are acceptable.

Empty input returns an empty result. Avoid `ASYNC` when the caller needs to observe completion. See [CALL](../reference/sql.md#call) for partition sizes and invocation rules.

## Configuration and Troubleshooting

For `IGNORE_*` options, precedence is current execution parameter > same-named environment variable > default. Set execution parameters with SQL `SET` or API `params`.

`NODE_EXEC_TIMEOUT` sets the node budget in milliseconds; the default `0` disables it. One budget covers the whole IF, including condition, THEN, and ELSE; branches do not reset the timer.

Fix missing tables, functions, fields, or incompatible types detected during compilation. Runtime recovery depends on the branch; request cancellation always terminates execution. Add `ORDER BY` after merging when result order matters.

Use [Observability](../operations/observability.md#common-metrics) to inspect node failures, merge recovery, and TIMEIN outcomes and confirm that partial results are acceptable.
