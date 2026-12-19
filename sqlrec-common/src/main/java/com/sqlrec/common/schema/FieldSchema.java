package com.sqlrec.common.schema;

import java.io.Serializable;

public final class FieldSchema implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String name;
    private final String type;

    public FieldSchema(String name, String type) {
        this.name = name;
        this.type = type;
    }

    public String getName() {
        return name;
    }

    public String getType() {
        return type;
    }

}
