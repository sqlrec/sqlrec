# Connecting Data Sources

Connectors map external stores such as Redis, Milvus, and JDBC databases to SQLRec tables. To use one, select a connector and provide its connection settings in `CREATE TABLE ... WITH (...)`.

```sql
CREATE TABLE user_profile (
  user_id BIGINT,
  country STRING,
  age INT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'redis',
  'url' = 'redis://localhost:6379/0'
);
```

## Choosing a Connector

| Connector | Primary use | Read | Write | Persistent | Special capability |
|-----------|-------------|------|-------|------------|--------------------|
| Redis | Online features, recall results, exposure history | Yes | Yes | Yes | Primary-key lookup, local cache |
| Milvus | Vector recall | Yes | Yes | Yes | Nearest-neighbor search |
| [OpenSearch](../reference/connectors/builtin-connectors.md#opensearch) | Text search | Yes | No | Yes | Key lookup, full-text matching, relevance or time ordering |
| JDBC | PostgreSQL, MySQL, and other relational databases | Yes | Yes | Yes | Filter pushdown, connection pooling |
| MongoDB | Document data | Yes | Yes | Yes | Complex filter pushdown |
| Kafka | Recommendation logs and behavior events | No | Yes | Managed by Kafka | Asynchronous message writes |
| [RocketMQ](../reference/connectors/builtin-connectors.md#rocketmq-connector) | Normal, delayed, and scheduled messages | No | Yes | Managed by RocketMQ | JSON messages with per-message broker acknowledgment |
| Filesystem | Demos, tests, and small static datasets | Yes | In memory only | No | Initial data from CSV or JSON |

`INSERT`, `UPDATE`, and `DELETE` on a Filesystem table change only the data in the current SQLRec process; they do not write back to the source file. Use this connector for demos and tests, not production persistence.

## What to Check Before Creating a Table

### Primary Key

Redis, Milvus, JDBC, MongoDB, and Filesystem tables should generally declare a primary key:

```sql
PRIMARY KEY (user_id) NOT ENFORCED
```

SQLRec can use this field for batched lookups and Join optimization. `NOT ENFORCED` means the declaration does not guarantee uniqueness. Whether one key can identify multiple rows depends on the connector's storage mode:

- Redis `list` mode and Filesystem use the primary key as a lookup key. Multiple rows, including identical rows, can share one key. Choose a field that groups the rows to retrieve, such as `user_id`.
- Redis `json` and `string` modes store one value per key; a write to the same key overwrites the old value.
- OpenSearch requires one primary-key column. Its value in `_source` must equal `_id` when converted to a string.
- For other connectors, uniqueness and write behavior depend on the implementation and the underlying store. See the [connector reference](../reference/connectors/builtin-connectors.md).

Declaring `PRIMARY KEY` therefore does not mean every row must have a unique key. In multi-row modes, it locates a group of rows.

### Data Types

Each SQL field type must be convertible to and from the actual source value. Prefer explicit types such as `BIGINT`, `DOUBLE`, `STRING`, and `ARRAY<FLOAT>` instead of relying on implicit conversion.

### Connection Address

`localhost` in an example works only when SQLRec and the data source share the same network environment. In Kubernetes, normally use a Service DNS name or another address reachable from the cluster.

## Querying and Writing

The Redis table above supports primary-key lookups and writes with `INSERT`:

```sql
SELECT * FROM user_profile WHERE user_id = 1001;

INSERT INTO user_profile VALUES (1001, 'CN', 25);
```

See [Built-in Connectors](../reference/connectors/builtin-connectors.md) for the operations each connector supports.

## Next Steps

- [Built-in Connectors](../reference/connectors/builtin-connectors.md): options, table examples, and limitations.
- [Custom Connector](../development/custom-connector.md): implement and register another data source adapter.
