package com.sqlrec.udf.llm;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

/** Each call owns a fresh request body. Runtime settings stay local. */
final class LlmOptions {
    final JsonObject request;
    final int timeoutMs;

    LlmOptions(JsonObject request, JsonObject runtime) {
        this.request = request;
        this.timeoutMs = runtime == null || !runtime.has("timeout_ms")
                ? 30000 : timeout(runtime.get("timeout_ms"));
    }

    private static int timeout(JsonElement value) {
        if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isNumber()) {
            try {
                int ms = value.getAsBigDecimal().intValueExact();
                if (ms > 0 && ms <= 300000) {
                    return ms;
                }
            } catch (ArithmeticException | NumberFormatException ignored) {
                // Report the same error for fractional and out-of-range values.
            }
        }
        throw new IllegalArgumentException("timeout_ms must be an integer between 1 and 300000");
    }
}
