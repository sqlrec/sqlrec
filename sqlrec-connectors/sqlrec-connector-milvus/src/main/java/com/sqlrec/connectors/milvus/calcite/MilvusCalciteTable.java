package com.sqlrec.connectors.milvus.calcite;

import com.sqlrec.common.schema.SqlRecCollection;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.schema.VectorSearchRequest;
import com.sqlrec.common.schema.VectorSearchResult;
import com.sqlrec.common.schema.VectorSearchable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.connectors.milvus.filter.MilvusFilterBuilder;
import com.sqlrec.connectors.milvus.handler.MilvusHandler;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class MilvusCalciteTable extends SqlRecKvTable implements VectorSearchable {
    private MilvusConfig milvusConfig;
    private transient MilvusHandler milvusHandler;

    public MilvusCalciteTable(MilvusConfig milvusConfig) {
        this.milvusConfig = milvusConfig;
        this.milvusHandler = new MilvusHandler(milvusConfig);
    }

    @Override
    protected Enumerable<Object[]> scanImpl(List<RexNode> filters) {
        List<Object[]> rows = milvusHandler.scan(filters);
        return Linq4j.asEnumerable(rows);
    }

    public Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keySet) {
        return milvusHandler.getByPrimaryKey(keySet);
    }

    @Override
    public List<VectorSearchResult> searchByEmbeddingImpl(VectorSearchRequest request) {
        return milvusHandler.searchByEmbedding(request);
    }

    @Override
    public boolean supportsJoinFilter(
            RexNode condition, int leftFieldCount, int rightFieldCount) {
        return MilvusFilterBuilder.supportsJoinFilter(
                condition, leftFieldCount, rightFieldCount);
    }

    @Override
    public @Nullable Collection getModifiableCollection() {
        return new MilvusCollection(this, milvusHandler);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return DataTypeUtils.getRelDataType(typeFactory, milvusConfig.fieldSchemas);
    }

    @Override
    public int getPrimaryKeyIndex() {
        return milvusConfig.primaryKeyIndex;
    }

    @Override
    public boolean onlyFilterByPrimaryKey() {
        return false;
    }

    public static class MilvusCollection extends SqlRecCollection {
        private final MilvusCalciteTable table;
        private final MilvusHandler milvusHandler;

        public MilvusCollection(MilvusCalciteTable table, MilvusHandler milvusHandler) {
            super(table.getTableName());
            this.table = table;
            this.milvusHandler = milvusHandler;
        }

        @Override
        public SqlRecTable getSqlRecTable() {
            return table;
        }

        @Override
        protected boolean addImpl(Object[] objects) {
            return milvusHandler.add(objects);
        }

        @Override
        protected boolean addAllImpl(Collection<? extends Object[]> rows) {
            // SQL INSERT must use the same bulk upsert path as the Flink sink.
            int batchSize = table.milvusConfig.batchSize != null && table.milvusConfig.batchSize > 0
                    ? table.milvusConfig.batchSize : 4096;
            List<Object[]> batch = new ArrayList<>(Math.min(batchSize, rows.size()));
            boolean modified = false;
            for (Object[] row : rows) {
                batch.add(row);
                if (batch.size() == batchSize) {
                    modified |= milvusHandler.addBatch(batch);
                    batch = new ArrayList<>(Math.min(batchSize, rows.size()));
                }
            }
            if (!batch.isEmpty()) {
                modified |= milvusHandler.addBatch(batch);
            }
            return modified;
        }

        @Override
        protected boolean removeImpl(Object[] objects) {
            return milvusHandler.remove(objects);
        }
    }
}
