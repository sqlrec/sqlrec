package com.sqlrec.udf.scalar;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class HttpPostFunctionTest {
    private final HttpPostFunction function = new HttpPostFunction();

    @Test
    void postsUtf8TextWithDefaultOrCustomHeaders() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            var headers = exchange.getRequestHeaders();
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String echo = exchange.getRequestMethod() + " " + headers.getFirst("Content-Type")
                    + " " + headers.getFirst("X-Source") + " " + body;
            byte[] bytes = echo.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        });
        server.createContext("/redirect", exchange -> {
            exchange.getResponseHeaders().set("Location", "/");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            String json = "{\"data\": {\"items\":[]}}";
            assertEquals("POST application/json null " + json, function.evaluate(url, json));
            assertEquals("POST text/plain batch 你好", function.evaluate(url, "你好",
                    "{\"content-type\":\"text/plain\",\"X-Source\":\"batch\"}"));
            var error = assertThrows(RuntimeException.class, () -> function.evaluate(url + "/redirect", ""));
            assertTrue(error.getMessage().contains("302"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void handlesNullsAndInvalidHeadersBeforeSending() {
        assertNull(function.evaluate(null, "{}"));
        assertNull(function.evaluate("invalid", null));
        var error = assertThrows(IllegalArgumentException.class, () ->
                function.evaluate("http://localhost", "{}", "{\"Authorization\":[\"secret\"]}"));
        assertFalse(error.getMessage().contains("secret"));
    }
}
