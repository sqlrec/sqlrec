# UDF Basics

A UDF (user-defined function) extends SQL expressions and SQLRec's table-processing capabilities. Built-in functions are ready to use. When they do not cover a business requirement, you can implement a custom UDF in Java.

## Function Types

| Type | Best for | Invocation | Result |
|------|----------|------------|--------|
| Scalar function | Testing, transforming, or calculating individual values | Use in expressions such as `SELECT`, `WHERE`, and `ORDER BY` | One value per row |
| Table function | Deduplicating, diversifying, merging, or sending a whole table to an external service | Use `CALL` | A `CacheTable`, or a side effect only |

For example, `array_contains` is a scalar function and `dedup` is a table function:

```sql
SELECT user_id
FROM user_info
WHERE array_contains(tags, 'vip') = true;

CACHE TABLE dedup_recall AS
CALL dedup(recall_item, exposed_item, 'item_id', 'item_id');
```

Regular SQL expressions can also use Calcite built-in functions such as `ABS`, `UPPER`, `COUNT`, and `ROW_NUMBER`. They require no registration. See [Scalar Functions](./scalar-functions.md#calcite-built-in-functions) for the supported list and compatibility notes.

## Engine support {#engine-support}

SQLRec registers its built-in UDFs automatically. In Flink SQL and Spark SQL, register the scalar functions listed below through the Hive UDF interface. The table covers SQLRec implementations only. An engine may have a built-in function with the same name, such as `array_contains` or `uuid`.

| Functions | SQLRec | Flink SQL | Spark SQL |
| --- | --- | --- | --- |
| `ip`, `inner_product`, `cosine`, `l2`, `l2_norm`, `random_vec`, `uuid` | Built in | Hive UDF | Hive UDF |
| [`http_post`](./scalar-functions.md#http-post) | Built in | Hive UDF | Hive UDF |
| [`llm_embed_text`, `llm_complete`, `ark_embed_image`](./scalar-functions.md#remote-model-functions) | Built in | Hive UDF | Hive UDF |
| `array_contains`, `array_contains_all`, `array_contains_any`, `get` | Built in | — | — |
| [`text_match`, `text_match_all`, `text_match_phrase`, `text_score`](./scalar-functions.md#text-search) | Text search only | — | — |
| [Table functions called with `CALL`](./table-functions.md#function-list) | Built in | — | — |
| [`batch_call_service`](./table-functions.md#batch-call-service) | — | `LATERAL TABLE` | — |

A dash means the project provides no direct registration for that engine. In Flink and Spark, `ip`, `inner_product`, `cosine` and `l2` compute scores per row. SQLRec's [Milvus Top K search](./scalar-functions.md#vector-search) requires the SQLRec query planner.

### Registering a scalar function {#registration}

The examples register `IpFunction` as `sqlrec_ip` to avoid name conflicts. Both queries return `32.0`. See the [scalar function list](./scalar-functions.md#sqlrec-built-in-scalar-functions) for other class names.

In **Flink SQL**, deploy the bundled `sqlrec-flink-<version>.jar` to the job, select a `HiveCatalog` and load `HiveModule`.

```sql
CREATE FUNCTION sqlrec_ip AS 'com.sqlrec.udf.scalar.IpFunction';
SELECT sqlrec_ip(ARRAY[1, 2, 3], ARRAY[4, 5, 6]);
```

In **Spark SQL**, enable Hive support and use `--jars` to make the same `sqlrec-flink-<version>.jar` available to the driver and executors. The bundle includes the remote model dependencies. The [temporary Hive UDF](https://spark.apache.org/docs/3.5.6/sql-ref-functions-udf-hive.html) is scoped to the current session.

```sql
CREATE TEMPORARY FUNCTION sqlrec_ip AS 'com.sqlrec.udf.scalar.IpFunction';
SELECT sqlrec_ip(array(1, 2, 3), array(4, 5, 6));
```

## Arguments and Results

- Pass a cached table name directly as a table-function argument. Wrap string arguments in single quotes, for example `'item_id'`.
- Scalar functions follow SQL expression type rules. See each function's return-value description for its `NULL` behavior.
- A returned table usually preserves the input fields or appends new fields. See each function's return-value description for the exact schema.
- SQLRec supplies runtime context parameters such as `ExecuteContext`, `ReadonlyContext`, and `DataContext`; do not pass them in SQL.

## Where to Go Next

- For row-by-row calculations in expressions, see [Scalar Functions](./scalar-functions.md).
- For processing or generating a cached table, see [Table Functions](./table-functions.md).
- When built-in functions are not enough, see [Custom UDFs](../../development/custom-udf.md).

::: tip UDFs and SQL functions
Use a Java UDF to reuse Java code or integrate an external capability. A business flow composed of several SQL statements is usually better expressed as a [SQL function](../../guides/recommendation-flow.md#complete-example).
:::
