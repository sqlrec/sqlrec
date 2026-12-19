package com.sqlrec.model;

import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ServiceConf;

public final class ModelTestSupport {
    private ModelTestSupport() {}

    public static String preparedServiceYaml(ModelController controller, ModelConf model, ServiceConf service) {
        service.setParams(controller.resolveParams(model, service.getParams()));
        return controller.getServiceK8sYaml(model, service);
    }
}
