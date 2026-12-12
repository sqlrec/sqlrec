package com.sqlrec.connectors.mongodb.handler;

import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.*;
import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.WriteModel;
import com.sqlrec.common.utils.CalciteValueUtils;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import com.sqlrec.connectors.mongodb.utils.MongoClientUtils;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;

import java.io.Serializable;
import java.util.*;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.apache.calcite.avatica.util.DateTimeUtils.MILLIS_PER_DAY;

public class MongoHandler implements Serializable {
    private static final long serialVersionUID = 1L;

    private final MongoConfig mongoConfig;
    private final MongoFilterTranslator filterTranslator;
    private transient volatile List<RelDataType> columnTypes;

    public MongoHandler(MongoConfig mongoConfig) {
        this.mongoConfig = mongoConfig;
        this.filterTranslator = new MongoFilterTranslator(mongoConfig);
    }

    public List<Object[]> scan(List<RexNode> filters) {
        MongoCollection<Document> collection = getCollection();
        Bson query = filterTranslator.buildQuery(filters);
        List<Object[]> rows = new ArrayList<>();
        try (MongoCursor<Document> cursor = collection.find(query).iterator()) {
            while (cursor.hasNext()) {
                rows.add(documentToRow(cursor.next()));
            }
        }
        return rows;
    }

    public Map<Object, List<Object[]>> getByPrimaryKey(Set<Object> keySet) {
        if (keySet == null || keySet.isEmpty()) {
            return Collections.emptyMap();
        }

        MongoCollection<Document> collection = getCollection();
        String primaryKey = mongoConfig.primaryKey;
        List<Object> keyList = keySet.stream().map(this::storageKey).collect(Collectors.toList());

        Map<Object, List<Object[]>> result = new HashMap<>();
        try (MongoCursor<Document> cursor = collection.find(Filters.in(primaryKey, keyList)).iterator()) {
            while (cursor.hasNext()) {
                Object[] row = documentToRow(cursor.next());
                RowTransformUtils.addRowToGroup(result, row, mongoConfig.primaryKeyIndex);
            }
        }
        return result;
    }

    public boolean upsert(Object[] data) {
        MongoCollection<Document> collection = getCollection();
        Document doc = rowToDocument(data);
        collection.replaceOne(
                primaryKeyFilter(data[mongoConfig.primaryKeyIndex]),
                doc,
                new ReplaceOptions().upsert(true)
        );
        return true;
    }

    public boolean delete(Object[] data) {
        MongoCollection<Document> collection = getCollection();
        collection.deleteOne(primaryKeyFilter(data[mongoConfig.primaryKeyIndex]));
        return true;
    }

    /**
     * Batched upsert via bulkWrite: one round trip for the whole batch instead of one
     * per row. Ordered (default) execution keeps row-by-row semantics: rows before a
     * failing row are committed and execution stops at the first failure.
     */
    public boolean upsertBatch(Collection<? extends Object[]> records) {
        if (records == null || records.isEmpty()) {
            return true;
        }
        MongoCollection<Document> collection = getCollection();
        List<WriteModel<Document>> writes = new ArrayList<>(records.size());
        for (Object[] data : records) {
            writes.add(new ReplaceOneModel<>(
                    primaryKeyFilter(data[mongoConfig.primaryKeyIndex]),
                    rowToDocument(data),
                    new ReplaceOptions().upsert(true)));
        }
        collection.bulkWrite(writes);
        return true;
    }

    public int updateBatch(List<Object[]> oldRows, List<Object[]> newRows, List<Integer> updateIndexes) {
        if (oldRows.isEmpty()) {
            return 0;
        }
        int keyIndex = mongoConfig.primaryKeyIndex;
        int idIndex = documentIdIndex();
        List<RelDataType> types = columnTypes();
        List<WriteModel<Document>> writes = new ArrayList<>(oldRows.size());
        for (int i = 0; i < oldRows.size(); i++) {
            Object[] oldRow = oldRows.get(i);
            Object[] newRow = newRows.get(i);
            if (updateIndexes.contains(idIndex) && !Objects.deepEquals(oldRow[idIndex], newRow[idIndex])) {
                throw new UnsupportedOperationException("MongoDB UPDATE cannot change _id");
            }
            Document values = new Document();
            for (int index : updateIndexes) {
                if (index != idIndex) {
                    values.put(mongoConfig.fieldSchemas.get(index).getName(),
                            adaptColumn(newRow[index], types.get(index), MongoHandler::toBson));
                }
            }
            if (!values.isEmpty()) {
                writes.add(new UpdateOneModel<>(primaryKeyFilter(oldRow[keyIndex]), new Document("$set", values)));
            }
        }
        if (writes.isEmpty()) {
            return 0;
        }
        BulkWriteResult result = getCollection().bulkWrite(writes);
        return result.wasAcknowledged() ? result.getMatchedCount() : writes.size();
    }

    private int documentIdIndex() {
        for (int i = 0; i < mongoConfig.fieldSchemas.size(); i++) {
            if ("_id".equals(mongoConfig.fieldSchemas.get(i).getName())) {
                return i;
            }
        }
        return -1;
    }

    public boolean deleteBatch(Collection<? extends Object[]> records) {
        if (records == null || records.isEmpty()) {
            return true;
        }
        MongoCollection<Document> collection = getCollection();
        List<WriteModel<Document>> writes = new ArrayList<>(records.size());
        for (Object[] data : records) {
            writes.add(new DeleteOneModel<>(primaryKeyFilter(data[mongoConfig.primaryKeyIndex])));
        }
        collection.bulkWrite(writes);
        return true;
    }


    private Object[] documentToRow(Document doc) {
        List<RelDataType> types = columnTypes();
        Object[] row = new Object[types.size()];
        for (int i = 0; i < types.size(); i++) {
            row[i] = adaptColumn(doc.get(mongoConfig.fieldSchemas.get(i).getName()), types.get(i), MongoHandler::fromBson);
        }
        return row;
    }

    private Document rowToDocument(Object[] row) {
        List<RelDataType> types = columnTypes();
        Document doc = new Document();
        for (int i = 0; i < types.size(); i++) {
            doc.put(mongoConfig.fieldSchemas.get(i).getName(), adaptColumn(row[i], types.get(i), MongoHandler::toBson));
        }
        return doc;
    }

    private List<RelDataType> columnTypes() {
        if (columnTypes == null) {
            columnTypes = mongoConfig.fieldSchemas.stream()
                    .map(field -> DataTypeUtils.getRelDataType(field.getType())).collect(Collectors.toList());
        }
        return columnTypes;
    }

    private Object storageKey(Object value) {
        if (mongoConfig.fieldSchemas == null || mongoConfig.fieldSchemas.isEmpty()) {
            return value;
        }
        return toBson(value, columnTypes().get(mongoConfig.primaryKeyIndex).getSqlTypeName());
    }

    private Bson primaryKeyFilter(Object value) {
        return Filters.eq(mongoConfig.primaryKey, storageKey(value));
    }

    private static Object adaptColumn(Object value, RelDataType type, BiFunction<Object, SqlTypeName, Object> adapter) {
        if (type.getSqlTypeName() == SqlTypeName.ARRAY && value instanceof List) {
            return ((List<?>) value).stream().map(element -> adaptColumn(element, type.getComponentType(), adapter))
                    .collect(Collectors.toList());
        }
        if (type.getSqlTypeName() == SqlTypeName.MAP && value instanceof Map) {
            Map<Object, Object> converted = new LinkedHashMap<>();
            ((Map<?, ?>) value).forEach((key, element) ->
                    converted.put(key, adaptColumn(element, type.getValueType(), adapter)));
            return converted;
        }
        return adapter.apply(value, type.getSqlTypeName());
    }

    private static Object fromBson(Object value, SqlTypeName type) {
        if (value == null) {
            return null;
        }
        switch (type) {
            case DATE: return Math.toIntExact(Math.floorDiv(((Date) value).getTime(), MILLIS_PER_DAY));
            case TIME: return (int) Math.floorMod(((Date) value).getTime(), MILLIS_PER_DAY);
            case TIMESTAMP:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE: return ((Date) value).getTime();
            case BINARY:
            case VARBINARY:
                return CalciteValueUtils.toCalcite(value instanceof Binary ? ((Binary) value).getData() : value, type);
            default: return value;
        }
    }

    private static Object toBson(Object value, SqlTypeName type) {
        if (value == null) {
            return null;
        }
        switch (type) {
            // DATE is epoch days, TIME is milliseconds since midnight, and BSON stores epoch milliseconds.
            case DATE: return new Date(((Number) value).longValue() * MILLIS_PER_DAY);
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE: return new Date(((Number) value).longValue());
            case BINARY:
            case VARBINARY: return CalciteValueUtils.toJava(value, type);
            default: return value;
        }
    }

    private MongoCollection<Document> getCollection() {
        MongoClient client = testMongoClient != null ? testMongoClient : MongoClientUtils.getOrCreate(mongoConfig.uri);
        MongoDatabase database = client.getDatabase(mongoConfig.database);
        return database.getCollection(mongoConfig.collection);
    }

    /** Test-only mock client, takes precedence over the shared client cache. */
    private MongoClient testMongoClient;

    /** Test-only: inject a mock client so getCollection() skips real connection setup. */
    void setMongoClientForTest(MongoClient client) {
        this.testMongoClient = client;
    }
}
