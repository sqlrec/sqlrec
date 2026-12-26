package com.sqlrec.connectors.redis.codec;

import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import org.apache.calcite.sql.type.SqlTypeName;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class StringCodec implements AbstractCodec {

    private SqlTypeName[] fieldTypes;
    private int primaryKeyIndex;

    @Override
    public void init(List<FieldSchema> fieldSchemas, int primaryKeyIndex) {
        if (fieldSchemas.size() != 2) {
            throw new IllegalArgumentException(
                    "String data structure requires exactly 2 fields: one primary key and one value, but got "
                            + fieldSchemas.size() + " fields");
        }
        this.fieldTypes = new SqlTypeName[]{
                DataTypeUtils.getRelDataType(fieldSchemas.get(0).getType()).getSqlTypeName(),
                DataTypeUtils.getRelDataType(fieldSchemas.get(1).getType()).getSqlTypeName()};
        this.primaryKeyIndex = primaryKeyIndex;
    }

    @Override
    public Object[] decode(byte[] bytes, String primaryKey) {
        String value = new String(bytes, StandardCharsets.UTF_8);
        int valueIndex = 1 - primaryKeyIndex;
        Object[] result = new Object[2];
        result[primaryKeyIndex] = RowTransformUtils.convertScalar(primaryKey, fieldTypes[primaryKeyIndex]);
        result[valueIndex] = RowTransformUtils.convertScalar(value, fieldTypes[valueIndex]);
        return result;
    }

    @Override
    public byte[] encode(Object[] objects) {
        int valueIndex = 1 - primaryKeyIndex;
        if (objects[valueIndex] == null) {
            throw new IllegalArgumentException("Redis string value cannot be null");
        }
        return objects[valueIndex].toString().getBytes(StandardCharsets.UTF_8);
    }
}
