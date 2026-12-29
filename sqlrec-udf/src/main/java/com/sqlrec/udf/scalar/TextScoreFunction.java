package com.sqlrec.udf.scalar;

/** The search backend supplies this value for each hit. */
public final class TextScoreFunction {
    public static double evaluate(String query, String field, String... moreFields) {
        throw new UnsupportedOperationException(
                "text_score is a placeholder UDF. Use it with a matching text search predicate in WHERE.");
    }
}
