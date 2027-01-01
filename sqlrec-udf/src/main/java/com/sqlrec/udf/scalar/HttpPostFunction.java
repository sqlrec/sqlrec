package com.sqlrec.udf.scalar;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.hive.ql.udf.UDFType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.TimeUnit;

@UDFType(deterministic = false)
public class HttpPostFunction extends UDF {
    private static final Gson GSON = new Gson();
    private static final OkHttpClient CLIENT = new OkHttpClient.Builder()
            .callTimeout(30, TimeUnit.SECONDS)
            .followRedirects(false)
            .retryOnConnectionFailure(false)
            .build();

    public String evaluate(String url, String body) {
        return evaluate(url, body, null);
    }

    public String evaluate(String url, String body, String headersJson) {
        if (url == null || body == null) {
            return null;
        }

        // Set Content-Type on the request so OkHttp leaves a caller's override intact.
        Request.Builder request = new Request.Builder()
                .url(url)
                .header("Content-Type", "application/json")
                .post(RequestBody.create(body, null));
        if (headersJson != null) {
            applyHeaders(request, headersJson);
        }

        try (Response response = CLIENT.newCall(request.build()).execute()) {
            if (!response.isSuccessful()) {
                throw new RuntimeException("HTTP POST failed with status " + response.code());
            }
            return response.body().string();
        } catch (IOException e) {
            throw new UncheckedIOException("HTTP POST failed", e);
        }
    }

    private static void applyHeaders(Request.Builder request, String headersJson) {
        try {
            JsonObject headers = GSON.fromJson(headersJson, JsonObject.class);
            if (headers == null) {
                throw new IllegalArgumentException();
            }
            for (var header : headers.entrySet()) {
                var value = header.getValue();
                if (!value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
                    throw new IllegalArgumentException();
                }
                request.header(header.getKey(), value.getAsString());
            }
        } catch (RuntimeException e) {
            // Parser and header validation errors can contain credentials.
            throw new IllegalArgumentException("http_post headers must be a JSON object of valid string headers");
        }
    }
}
