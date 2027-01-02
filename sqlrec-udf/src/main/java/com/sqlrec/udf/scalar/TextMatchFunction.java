package com.sqlrec.udf.scalar;

/** The connector returns a positive score for a match and zero otherwise. */
public final class TextMatchFunction {
    public static double evaluate(String query, String field, String... moreFields) {
        throw new UnsupportedOperationException(
                "Text matching requires a text search JOIN with ORDER BY and LIMIT.");
    }
}
