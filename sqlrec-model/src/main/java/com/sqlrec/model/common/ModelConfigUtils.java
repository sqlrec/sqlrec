package com.sqlrec.model.common;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;

public final class ModelConfigUtils {
    private static final Gson PRETTY_GSON = new GsonBuilder()
            .setPrettyPrinting()
            .disableHtmlEscaping()
            .create();

    private ModelConfigUtils() {
    }

    public static String toPrettyJson(JsonElement json) {
        return PRETTY_GSON.toJson(json) + "\n";
    }
}
