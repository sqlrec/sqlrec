package com.sqlrec.common.rest;

import com.sqlrec.common.internal.http.JsonHttpTransport;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.common.internal.utils.MetricsUtils;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class RestApiTransport {
    private static volatile OkHttpClient client = new OkHttpClient.Builder()
            .connectTimeout(30, TimeUnit.SECONDS)
            .readTimeout(30, TimeUnit.SECONDS)
            .writeTimeout(30, TimeUnit.SECONDS)
            .build();

    private RestApiTransport() {
    }

    static void setHttpClientForTest(OkHttpClient mockClient) {
        client = mockClient;
    }

    static <T> T post(String url, RequestData request, Class<T> responseType,
                      Supplier<T> emptyResponse, String username, String password) {
        String authorization = authorization(username, password);
        if (url == null || url.isEmpty()) {
            throw new IllegalArgumentException("url is null or empty");
        }
        try {
            String json = JsonUtils.toJson(request);
            String body = JsonHttpTransport.post(client, url, json, authorization);
            MetricsUtils.recordServiceBytes("sqlrec", json, body);
            T response = JsonUtils.fromJson(body, responseType);
            return response != null ? response : emptyResponse.get();
        } catch (IOException e) {
            throw new RuntimeException("Failed to call remote sqlrec api: " + e.getMessage(), e);
        }
    }

    private static String authorization(String username, String password) {
        if (username == null && password == null) {
            return null;
        }
        if (username == null || password == null) {
            throw new IllegalArgumentException("both username and password are required");
        }
        return Credentials.basic(username, password, StandardCharsets.UTF_8);
    }
}
