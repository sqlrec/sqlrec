package com.sqlrec.connectors.opensearch;

import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.TextSearchRequest;
import com.sqlrec.common.schema.TextSearchResult;
import com.sqlrec.common.schema.TextSearchable;
import com.sqlrec.common.utils.DataTypeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class OpenSearchCalciteTable extends SqlRecKvTable implements TextSearchable {
    private final List<FieldSchema> fields;
    private final int primaryKey;
    private final OpenSearchClient client;

    public OpenSearchCalciteTable(ConnectorTableMetadata metadata) {
        fields = metadata.getFieldSchemas();
        primaryKey = metadata.getPrimaryKeyIndex();
        var options = metadata.getOptions();
        client = new OpenSearchClient(options, fields, primaryKey);
        int size = Integer.parseInt(options.getOrDefault("max-cache-size", "0"));
        int ttl = Integer.parseInt(options.getOrDefault("cache-ttl", "30"));
        if (size > 0 && ttl > 0) initCache(size, ttl);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory factory) {
        return DataTypeUtils.getRelDataType(factory, fields);
    }

    @Override
    public int getPrimaryKeyIndex() {
        return primaryKey;
    }

    @Override
    public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keys) {
        return client.multiGet(keys);
    }

    @Override
    public void validateTextSearch(RexNode condition, List<RexNode> projects, List<RelFieldCollation> orderBy) {
        new OpenSearchQueryBuilder(fields, null).validate(condition, projects, orderBy);
    }

    @Override
    public List<TextSearchResult> searchByTextImpl(TextSearchRequest request) {
        var builder = new OpenSearchQueryBuilder(fields, request.getFilter());
        var body = builder.build(request);
        return body.isEmpty() ? List.of() : client.search(body, request.getProjects().size(), builder.primaryIndex());
    }

    @Override
    protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
        throw new UnsupportedOperationException("OpenSearch requires a primary key lookup or a text search join");
    }

    @Override
    public Collection<?> getModifiableCollection() {
        throw new UnsupportedOperationException("OpenSearch tables are read-only");
    }
}
