package com.sqlrec.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.utils.TableFactoryUtils;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** A private, refreshed index for each SQL integration suite. */
public final class OpenSearchTestIndex implements AutoCloseable {
    private static final String URL = System.getenv().getOrDefault("SQLREC_TEST_OPENSEARCH_URL",
            "http://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":"
                    + System.getenv().getOrDefault("OPENSEARCH_HTTP_PORT", "30026")).replaceFirst("/+$", "");
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newHttpClient();
    private final String index = "sqlrec_search_" + UUID.randomUUID();
    private boolean created;

    public OpenSearchCalciteTable create() throws Exception {
        // One shard gives all documents the same term statistics for score comparisons.
        request("PUT", "", """
                {"settings":{"number_of_shards":1,"number_of_replicas":0},
                 "mappings":{"properties":{
                   "id":{"type":"long"}, "title":{"type":"text"}, "body":{"type":"text"},
                   "lang":{"type":"keyword"}, "category":{"type":"integer"}, "tags":{"type":"keyword"},
                   "published":{"type":"long"}, "active":{"type":"boolean"}, "price":{"type":"long"}
                 }}}
                """);
        created = true;
        StringBuilder bulk = new StringBuilder();
        String documents = """
                {"id":101,"title":"red fox","body":"quiet forest","lang":"en","category":7,"tags":["forest","canine"],"published":100,"active":true,"price":400}
                {"id":102,"title":"blue whale","body":"red fox","lang":"en","category":9,"tags":["ocean","mammal"],"published":500,"active":true,"price":200}
                {"id":103,"title":"red agile fox","body":"red fox jumps","lang":"fr","category":7,"tags":["forest","active"],"published":300,"active":false,"price":250}
                {"id":104,"title":"fox red","body":"blue river","lang":"en","category":9,"tags":["river"],"published":400,"active":true,"price":300}
                {"id":105,"title":"red panda","body":"fox cub","category":7,"tags":[],"published":500,"active":false,"price":150}
                {"id":106,"title":"sleeping fox","body":"quiet meadow","lang":"en","category":8,"tags":["forest"],"active":true,"price":100}
                {"id":107,"title":"red bicycle","body":"city commute","lang":"en","category":8,"tags":["city"],"published":600,"active":false,"price":500}
                {"id":108,"title":"latest news","body":"city park","lang":"en","category":7,"tags":["city"],"published":900,"active":true,"price":150}
                {"id":109,"title":"无线耳机","body":"蓝牙耳机","lang":"zh","category":9,"tags":["科技"],"published":800,"active":true,"price":300}
                """;
        for (String doc : documents.lines().toList()) {
            bulk.append(JSON.writeValueAsString(Map.of("index", Map.of("_id", JSON.readTree(doc).get("id").asText()))))
                    .append('\n').append(doc).append('\n');
        }
        JsonNode result = request("POST", "/_bulk?refresh=true", bulk.toString());
        assertFalse(result.path("errors").asBoolean(true), result::toString);

        var columns = List.of(new FieldSchema("id", "BIGINT"), new FieldSchema("title", "STRING"),
                new FieldSchema("body", "STRING"), new FieldSchema("lang", "STRING"),
                new FieldSchema("category", "INT"), new FieldSchema("tags", "ARRAY<STRING>"),
                new FieldSchema("published", "BIGINT"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("price", "BIGINT"));
        var factory = TableFactoryUtils.getTableFactory("opensearch");
        assertNotNull(factory, "ConnectorTableFactory SPI registration");
        var table = (OpenSearchCalciteTable) factory.createTable(new ConnectorTableMetadata(
                Consts.DEFAULT_SCHEMA_NAME, "docs", Map.of("url", URL, "index", index, "max-cache-size", "100"),
                columns, List.of("id")));
        table.setTableName("docs");
        return table;
    }

    JsonNode request(String method, String path, String body) throws Exception {
        var req = HttpRequest.newBuilder(URI.create(URL + "/" + index + path))
                .timeout(Duration.ofSeconds(15)).header("Content-Type", "application/json")
                .method(method, body.isEmpty() ? HttpRequest.BodyPublishers.noBody() :
                        HttpRequest.BodyPublishers.ofString(body)).build();
        var response = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response::body);
        return JSON.readTree(response.body());
    }

    @Override
    public void close() throws Exception {
        try {
            if (created) request("DELETE", "", "");
        } finally {
            http.close();
        }
    }
}
