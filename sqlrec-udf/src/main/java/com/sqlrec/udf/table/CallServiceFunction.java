package com.sqlrec.udf.table;

import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.common.runtime.ReadonlyContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.JsonRows;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.udf.inference.PredictionClient;
import com.sqlrec.udf.inference.PredictionRequestEncoder;
import com.sqlrec.udf.inference.PredictionResult;
import okhttp3.OkHttpClient;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

public class CallServiceFunction {
    private final PredictionClient predictionClient;

    public CallServiceFunction() {
        this.predictionClient = PredictionClient.getDefault();
    }

    public CallServiceFunction(OkHttpClient httpClient) {
        this.predictionClient = new PredictionClient(httpClient);
    }

    public CacheTable evaluate(ReadonlyContext context, String serviceName, CacheTable input) {
        ResolvedService service = resolveService(context, serviceName);
        return predict(service, input, rows -> JsonRows.encodeRows(
                rows, service.inputFields(), input.getDataFields()));
    }

    public CacheTable evaluate(ReadonlyContext context, String serviceName, CacheTable user, CacheTable item) {
        ResolvedService service = resolveService(context, serviceName);
        List<Object[]> userRows = RowTransformUtils.materializeRows(user);
        if (userRows.size() != 1) {
            throw new RuntimeException("User table must have exactly one row");
        }
        return predict(service, item, rows -> PredictionRequestEncoder.encodeUserItems(
                userRows, rows, service.inputFields(), user.getDataFields(), item.getDataFields()));
    }

    private CacheTable predict(ResolvedService service, CacheTable input, Function<List<Object[]>, String> encode) {
        List<RelDataTypeField> fields = DataTypeUtils.addTypeFields(input.getDataFields(), service.outputFields);
        List<Object[]> rows = RowTransformUtils.materializeRows(input);
        if (rows.isEmpty()) {
            return resultTable(rows, fields);
        }

        ServiceConf config = service.config;
        Map<String, Object> predictions = predictionClient.predict(config.getUrl(), encode.apply(rows), config.getParams());
        return resultTable(mergePredictions(rows, predictions, service.outputFields), fields);
    }

    private static ResolvedService resolveService(ReadonlyContext context, String serviceName) {
        ServiceConf serviceConfig = context.getServiceConfig(serviceName);
        if (serviceConfig == null) {
            throw new RuntimeException("Service " + serviceName + " not exist or formate error");
        }
        if (StringUtils.isEmpty(serviceConfig.getUrl())) {
            throw new RuntimeException("Service " + serviceName + " url is empty");
        }
        ModelController controller = context.getModelController(serviceConfig.getModelConfig());
        if (controller == null) {
            throw new RuntimeException("model controller not exist for " + serviceName);
        }
        return new ResolvedService(
                serviceConfig,
                controller.getOutputFields(serviceConfig.getModelConfig())
        );
    }

    private static CacheTable resultTable(
            List<Object[]> rows,
            List<RelDataTypeField> fields
    ) {
        return new CacheTable("output", Linq4j.asEnumerable(rows), fields);
    }

    public static List<Object[]> mergePredictions(
            List<Object[]> inputData,
            Map<String, Object> predictions,
            List<FieldSchema> outputFields) {
        List<Object[]> newData = new ArrayList<>(inputData.size());
        PredictionResult result = new PredictionResult(predictions, inputData.size());

        for (int i = 0; i < inputData.size(); i++) {
            Object[] inputRow = inputData.get(i);
            Object[] newRow = Arrays.copyOf(inputRow, inputRow.length + outputFields.size(), Object[].class);

            for (int j = 0; j < outputFields.size(); j++) {
                FieldSchema field = outputFields.get(j);
                newRow[inputRow.length + j] = result.getValue(field.getName(), i);
            }

            newData.add(newRow);
        }

        return newData;
    }

    private static final class ResolvedService {
        private final ServiceConf config;
        private final List<FieldSchema> outputFields;

        private ResolvedService(ServiceConf config, List<FieldSchema> outputFields) {
            this.config = config;
            this.outputFields = outputFields;
        }

        private List<FieldSchema> inputFields() {
            return config.getModelConfig().getInputFields();
        }
    }
}
