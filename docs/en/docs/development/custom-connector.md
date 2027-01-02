# Building a Custom Connector

A custom connector integrates another storage system with SQLRec. A complete implementation normally includes:

1. option definitions and a parsed configuration object;
2. a Handler or Client for the external system;
3. a Calcite Table implementation;
4. a `ConnectorTableFactory`;
5. a Java SPI registration file.

Use a built-in connector with similar capabilities as a guide to organizing your factory, table, and handler. Build third-party connectors with the public interfaces in `sqlrec-common` and Calcite APIs to avoid relying on SQLRec implementation details.

## Choose a Reference Implementation

| Requirement | Reference module |
|-------------|------------------|
| Primary-key lookup and local cache | `sqlrec-connector-redis` |
| Relational database and complex filter pushdown | `sqlrec-connector-jdbc` |
| Document database | `sqlrec-connector-mongodb` |
| Vector search | `sqlrec-connector-milvus` |
| Text search | `sqlrec-connector-opensearch` |
| Write-only sink | `sqlrec-connector-kafka` |
| Minimal readable/writable key-value implementation | `sqlrec-connector-filesystem` |

## Choose Table Capabilities

### `SqlRecTable`

`SqlRecTable` is the minimum base class. If the source is not key-value oriented, extend it and implement Calcite's `ScannableTable`, `FilterableTable`, or `ModifiableTable` as needed. The Kafka connector follows this pattern.

### `SqlRecKvTable`

Extend `SqlRecKvTable` when you need batched primary-key lookup, filtering, and writes. Implement at least:

```java
protected Enumerable<Object[]> scanImpl(List<RexNode> filters);

public Map<Object, List<Object[]>> getByPrimaryKeyImpl(
    Set<Object> keySet
);

public RelDataType getRowType(RelDataTypeFactory typeFactory);

public Collection getModifiableCollection();

public int getPrimaryKeyIndex();
```

`scanImpl()` must apply every supplied filter. If it cannot handle a predicate, throw `UnsupportedOperationException` before querying the store. Non-key KV joins use the returned rows directly, so dropping a condition can produce false matches.

`getByPrimaryKeyImpl()` should fetch all keys in one batch instead of making one network request per key. Its `List<Object[]>` result allows multiple rows per lookup key; retain every matching row when the source permits duplicate keys.

Keep the default `onlyFilterByPrimaryKey()` if the source supports only key filters. Override it only when the connector correctly handles broader filters, as JDBC and MongoDB do.

### `VectorSearchable`

A Table that supports vector search also implements:

```java
public interface VectorSearchable extends org.apache.calcite.schema.Table {
    String getTableName();

    void validateFilter(RexNode condition);

    List<VectorSearchResult> searchByEmbeddingImpl(
        VectorSearchRequest request
    );
}
```

`VectorSearchable` is an optional capability interface for Calcite tables. Implementations provide `getTableName()` and Table's schema methods so the shared search wrapper can convert row types and record logs and metrics; extending `SqlRecTable` is not required. Milvus extends `SqlRecKvTable`, and its existing base class and implementation already provide these methods.

### TextSearchable

The OpenSearch table extends `SqlRecKvTable` for primary-key access and implements `TextSearchable` for [text search](../reference/udf/scalar-functions.md#text-search). Implement these methods.

```java
public interface TextSearchable extends org.apache.calcite.schema.Table {
    String getTableName();
    void validateTextSearch(RexNode condition, List<RexNode> projects,
                            List<RelFieldCollation> orderBy);
    List<TextSearchResult> searchByTextImpl(TextSearchRequest request);
}
```

`TextSearchRequest` provides a bound filter, extra expressions (`getProjects()`), sort keys and top K. For N document columns, index `N + i` in a predicate or sort key refers to expression i. The filter includes score comparisons. Apply the entire filter and ordering before taking top K. Return document columns in `TextSearchResult.row` and one value per expression in `values`, including expressions used only for filtering or sorting.

### Bind lookup parameters

Text connectors use `validateTextSearch` to check the filter, expressions and ordering together. Vector connectors use `validateFilter`. Check every branch during planning and throw `IllegalArgumentException` for unsupported predicates. The default vector implementation rejects filtered lookups.

When migrating an existing connector, obtain a `BoundFilter` from `request.getFilter()`. The previous `getLeftRow()` and `getFilterCondition()` methods have been removed. SQLRec binds parameters and simplifies boolean conditions for each row.

- Apply `filter.getCondition()` for the current row. A null condition means no filtering is required.
- Each of `text_match`, `text_match_all`, and `text_match_phrase` specifies its own match mode. Return a positive `DOUBLE` for a hit and zero for a miss.
- Each `RexInputRef` uses a zero-based index into the right table columns followed by the computed columns.
- Read `RexDynamicParam` values and literals with `filter.value(node)`. Projected expressions share the same parameters. Arrays remain lists.

## Implementation Steps

### 1. Define Options

```java
public final class ExampleOptions {
    public static final String CONNECTOR_IDENTIFIER = "example";

    public static final ConfigOption<String> URL = new ConfigOption<>(
        "url",
        null,
        "Example server URL",
        null,
        String.class
    );

    private ExampleOptions() {
    }
}
```

Parse table properties into a dedicated configuration class. In addition to connector-specific settings, it normally stores:

```java
public List<FieldSchema> fieldSchemas;
public String primaryKey;
public Integer primaryKeyIndex;
```

Reject missing required values while creating the table, with an actionable message, rather than failing on the first query.

### 2. Implement Data Access

Keep SDK usage, pooling, serialization, and retry behavior in a Handler or Client instead of putting all storage logic in the Calcite Table. Cover the capabilities the connector exposes:

- batched primary-key reads;
- scans or pushed-down filters;
- batched writes/upserts and deletes;
- type conversion, `NULL`, and resource cleanup;
- bounded timeouts and the distinction between retryable and permanent errors.

### 3. Implement the Table

Use `DataTypeUtils.getRelDataType()` from `sqlrec-common` to turn the factory's `List<FieldSchema>` into a Calcite row type. This applies the same SQL type rules as the built-in connectors, including decimal precision, nested `ARRAY` and `MAP` types, and `NOT NULL` constraints. Return each `Object[]` in the same column order as `config.fieldSchemas`.

```java
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.utils.DataTypeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ExampleCalciteTable extends SqlRecKvTable {
    private final ExampleConfig config;
    private final ExampleHandler handler;

    public ExampleCalciteTable(ExampleConfig config) {
        this.config = config;
        this.handler = new ExampleHandler(config);
        initCache(config.maxCacheSize, config.cacheTtlSeconds);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return DataTypeUtils.getRelDataType(typeFactory, config.fieldSchemas);
    }

    @Override
    public int getPrimaryKeyIndex() {
        return config.primaryKeyIndex;
    }

    @Override
    public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keys) {
        return handler.batchGet(keys);
    }

    @Override
    protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
        return Linq4j.asEnumerable(handler.scan(filters));
    }

    @Override
    public Collection getModifiableCollection() {
        return new ExampleCollection(this, handler);
    }
}
```

The example leaves storage-specific code to the connector. Extend `SqlRecCollection` in `ExampleCollection` to implement writes and deletes. The handler can use the following helpers from `com.sqlrec.common.utils`.

| Task | Helper |
|------|--------|
| Group batch results by key and retain every matching row | `RowTransformUtils.groupRowsByKey(rows, config.primaryKeyIndex)` |
| Convert dates and times between Java and Calcite | `CalciteValueUtils.toCalcite()` and `CalciteValueUtils.toJava()` |
| Extract a key from a single equality predicate | `FilterUtils.extractPrimaryKeyValue()` |
| Encode and decode JSON or Protobuf using the table schema | `JsonRows` and `ProtobufRowCodec` |

For Flink sinks, `com.sqlrec.common.connector.ChangelogBatchBuffer` batches consecutive writes or deletes in order. Call `flushIfDue()` on the sink thread to check the interval and `flush()` on checkpoints and close.

### 4. Implement the Factory

```java
public final class ExampleCalciteTableFactory implements ConnectorTableFactory {
    @Override
    public Table createTable(ConnectorTableMetadata metadata) {
        ExampleConfig config = ExampleOptions.getConfig(metadata.getOptions());
        config.fieldSchemas = metadata.getFieldSchemas();
        config.primaryKey = metadata.requireSinglePrimaryKey();
        config.primaryKeyIndex = metadata.getPrimaryKeyIndex();
        return new ExampleCalciteTable(config);
    }

    @Override
    public String getConnectorName() {
        return ExampleOptions.CONNECTOR_IDENTIFIER;
    }
}
```

SQLRec supplies the database, table name, `WITH` options, fields and primary key columns in `ConnectorTableMetadata`. Use `requireSinglePrimaryKey()` and `getPrimaryKeyIndex()` for connectors that require a single key column. Connectors without a key can use just the options and fields.

### 5. Register the SPI

Create:

```text
src/main/resources/META-INF/services/com.sqlrec.common.schema.ConnectorTableFactory
```

Its content is the fully qualified factory class:

```text
com.example.sqlrec.connector.ExampleCalciteTableFactory
```

Put the connector JAR and runtime dependencies on SQLRec's classpath, then restart every instance.

## Thread Safety and Connections

Table instances are shared across queries. Therefore:

- never store current-query filters, result rows, or pagination state in Table fields;
- use a thread-safe client or a connection pool;
- share clients or pools between tables with the same connection settings where practical;
- configure bounded connection, query, and write timeouts;
- confirm cache-expiration and consistency requirements before enabling the local `SqlRecKvTable` cache.

## Suggested Layout

```text
sqlrec-connector-example/
├── pom.xml
└── src/main/
    ├── java/com/example/sqlrec/connector/
    │   ├── ExampleOptions.java
    │   ├── ExampleConfig.java
    │   ├── ExampleHandler.java
    │   ├── ExampleCalciteTable.java
    │   └── ExampleCalciteTableFactory.java
    └── resources/META-INF/services/
        └── com.sqlrec.common.schema.ConnectorTableFactory
```

## Release Checklist

- Test valid and missing table options.
- Test batched primary-key lookup, including missing keys and type conversion.
- Test filters that can and cannot be pushed down.
- Test cache invalidation after `INSERT`, `UPDATE`, and `DELETE`.
- Test concurrent queries and client disconnect/recovery.
- Confirm that the SPI file is packaged and the connector identifier is unique.

Interfaces and base classes may evolve. Use the current `sqlrec-common` and built-in connector source as authoritative.
