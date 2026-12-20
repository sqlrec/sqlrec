package com.sqlrec.udf.inference;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.JsonUtils;
import org.apache.calcite.rel.type.RelDataTypeField;

import java.util.ArrayList;
import java.util.List;

/** Model input selection for user-item prediction requests. */
public final class PredictionRequestEncoder {
    private static final Gson gson = JsonUtils.getGson();

    private PredictionRequestEncoder() {
    }

    /** Encodes the first user row and all item rows as separate feature column arrays. */
    public static String encodeUserItems(
            List<Object[]> userRows, List<Object[]> itemRows, List<FieldSchema> modelFields,
            List<RelDataTypeField> userDataFields, List<RelDataTypeField> itemDataFields) {
        JsonObject request = new JsonObject();
        List<FieldSchema> itemFields = new ArrayList<>();
        for (FieldSchema field : modelFields) {
            int index = DataTypeUtils.findFieldIndex(userDataFields, field.getName());
            if (index < 0) {
                itemFields.add(field);
            } else if (!userRows.isEmpty()) {
                JsonArray values = new JsonArray();
                values.add(gson.toJsonTree(userRows.get(0)[index]));
                request.add(field.getName(), values);
            }
        }
        boolean hasItemColumn = false;
        for (FieldSchema field : itemFields) {
            int index = DataTypeUtils.findFieldIndex(itemDataFields, field.getName());
            if (index >= 0) {
                JsonArray values = new JsonArray();
                for (Object[] row : itemRows) {
                    values.add(gson.toJsonTree(row[index]));
                }
                request.add(field.getName(), values);
                hasItemColumn = true;
            }
        }
        if (!hasItemColumn && itemRows.size() > 1 && request.size() > 0) {
            // The service infers the batch size from the longest column.
            JsonArray column = request.entrySet().iterator().next().getValue().getAsJsonArray();
            JsonElement value = column.get(0);
            for (int i = 1; i < itemRows.size(); i++) {
                column.add(value);
            }
        }
        return gson.toJson(request);
    }
}
