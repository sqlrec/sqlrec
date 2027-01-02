package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.TextSearchResult;
import com.sqlrec.common.utils.RowTransformUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

final class OpenSearchClient {
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final ObjectMapper JSON = new ObjectMapper();

    private final String endpoint;
    private final String authorization;
    private final Duration timeout;
    private final List<FieldSchema> fields;
    private final int primaryKey;

    OpenSearchClient(Map<String, String> options, List<FieldSchema> fields, int primaryKey) {
        this.fields = fields;
        this.primaryKey = primaryKey;
        String url = options.getOrDefault("url", "");
        String index = options.getOrDefault("index", "");
        URI uri = URI.create(url);
        if (uri.getHost() == null || !("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()))
                || uri.getQuery() != null || uri.getFragment() != null || uri.getUserInfo() != null
                || !index.matches("[a-z0-9.][a-z0-9._-]*") || index.equals(".") || index.equals("..")) {
            throw new IllegalArgumentException("OpenSearch requires an HTTP(S) url and a single index name");
        }
        endpoint = url.replaceFirst("/+$", "") + "/" + index + "/";
        timeout = Duration.ofMillis(Long.parseLong(options.getOrDefault("timeout-ms", "10000")));
        if (timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("Invalid timeout-ms");
        String user = options.get("username");
        String password = options.get("password");
        if ((user == null) != (password == null)) {
            throw new IllegalArgumentException("Specify both OpenSearch username and password");
        }
        authorization = user == null ? null : "Basic " + Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    Map<Object, List<Object[]>> multiGet(Set<Object> keys) {
        if (keys.isEmpty()) return Map.of();
        var ids = keys.stream().map(Object::toString).collect(Collectors.toList());
        JsonNode docs = post("_mget", Map.of("ids", ids)).path("docs");
        if (!docs.isArray() || docs.size() != ids.size()) throw new IllegalStateException("Incomplete _mget result");
        Map<Object, List<Object[]>> rows = new HashMap<>();
        for (JsonNode doc : docs) {
            if (doc.has("error") || !doc.has("found")) throw new IllegalStateException("OpenSearch _mget item failed");
            if (doc.path("found").asBoolean()) {
                Object[] row = readRow(doc);
                rows.put(row[primaryKey], Collections.singletonList(row));
            }
        }
        return rows;
    }

    List<TextSearchResult> search(Map<String, Object> body, int scoreCount, int primaryIndex) {
        String path = "_search?allow_partial_search_results=false";
        if (scoreCount > 1) path += "&include_named_queries_score=true";
        JsonNode response = post(path, body);
        JsonNode hits = response.path("hits").path("hits");
        if (!hits.isArray() || response.path("timed_out").asBoolean() || response.path("terminated_early").asBoolean()
                || response.path("_shards").path("failed").asInt() > 0) {
            throw new IllegalStateException("Incomplete OpenSearch result");
        }
        List<TextSearchResult> result = new ArrayList<>();
        for (JsonNode hit : hits) {
            Object[] values = new Object[scoreCount];
            if (scoreCount > 0) {
                if (!hit.path("_score").isNumber()) throw new IllegalStateException("Missing OpenSearch score");
                values[primaryIndex] = hit.get("_score").doubleValue();
            }
            JsonNode named = hit.path("matched_queries");
            if (scoreCount > 1 && !named.isObject()) {
                throw new UnsupportedOperationException("Multiple scores require include_named_queries_score");
            }
            for (int i = 0; i < scoreCount; i++) {
                if (i == primaryIndex) continue;
                JsonNode score = named.get("s" + i);
                if (score != null && !score.isNumber()) throw new IllegalStateException("Invalid named score");
                values[i] = score == null ? 0d : score.doubleValue();
            }
            result.add(new TextSearchResult(readRow(hit), values));
        }
        return result;
    }

    private Object[] readRow(JsonNode hit) {
        JsonNode source = hit.path("_source");
        Object[] row = RowTransformUtils.projectRow(fields,
                field -> JSON.convertValue(source.get(field.getName()), Object.class));
        if (row[primaryKey] == null || !row[primaryKey].toString().equals(hit.path("_id").asText())) {
            throw new IllegalArgumentException("OpenSearch _source primary key must match _id");
        }
        return row;
    }

    private JsonNode post(String path, Map<String, Object> body) {
        try {
            var request = HttpRequest.newBuilder(URI.create(endpoint + path)).timeout(timeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)));
            if (authorization != null) request.header("Authorization", authorization);
            var response = HTTP.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
            int status = response.statusCode();
            if (status == 400) throw new IllegalArgumentException("OpenSearch rejected " + path + " (HTTP 400)");
            if (status != 200) throw new IllegalStateException("OpenSearch " + path + " failed (HTTP " + status + ")");
            return JSON.readTree(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("OpenSearch request interrupted", e);
        } catch (IOException e) {
            throw new UncheckedIOException("OpenSearch request failed", e);
        }
    }
}
