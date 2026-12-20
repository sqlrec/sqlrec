package com.sqlrec.udf.inference;

import com.sqlrec.common.internal.utils.JsonUtils;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PredictionResultTest {
    @Test
    void preservesExplicitNullAndMatchesRowsByPosition() {
        var predictions = new PredictionResult(
                JsonUtils.parseJsonToMap("{\"id\":[99,100],\"score\":[0.5,null]}"), 2);

        Map<String, Object> secondRow = new LinkedHashMap<>();
        predictions.forEachValue(1, secondRow::put);
        assertEquals(100L, secondRow.get("id"));
        assertTrue(secondRow.containsKey("score"));
        assertNull(secondRow.get("score"));
        assertEquals(0.5, predictions.getValue("score", 0));
        assertNull(predictions.getValue("missing", 0));
    }

    @Test
    void absentColumnsPreserveTheExistingMergeBehavior() {
        for (String json : new String[]{"null", "{}"}) {
            var predictions = new PredictionResult(JsonUtils.parseJsonToMap(json), 1);
            Map<String, Object> input = new LinkedHashMap<>(Map.of("id", 1L));
            predictions.forEachValue(0, input::put);
            assertEquals(Map.of("id", 1L), input);
            assertNull(predictions.getValue("score", 0));
        }
    }

    @Test
    void rejectsInvalidColumnarResponses() {
        for (String json : new String[]{"{\"score\":null}", "{\"score\":0.5}",
                "{\"score\":[0.5]}", "{\"score\":[0.5,0.6,0.7]}",
                "{\"valid\":[0,1],\"wrong\":[2]}"}) {
            assertThrows(IllegalArgumentException.class, () -> new PredictionResult(JsonUtils.parseJsonToMap(json), 2), json);
        }
        assertThrows(IllegalArgumentException.class, () -> new PredictionResult(Map.of("score", 0.5), 1));
    }
}
