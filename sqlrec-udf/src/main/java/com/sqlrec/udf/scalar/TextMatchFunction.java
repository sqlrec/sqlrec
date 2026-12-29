package com.sqlrec.udf.scalar;

/** SQL placeholder shared by text_match, text_match_all and text_match_phrase. */
public final class TextMatchFunction {
    public static boolean evaluate(String query, String field, String... moreFields) {
        throw new UnsupportedOperationException(
                "Text matching is a placeholder UDF. Use it in WHERE with a text search JOIN, ORDER BY and LIMIT.");
    }
}
