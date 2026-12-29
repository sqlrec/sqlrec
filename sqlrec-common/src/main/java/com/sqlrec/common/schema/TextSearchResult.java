package com.sqlrec.common.schema;

/** One document and the scores requested in {@link TextSearchRequest#getScores()} order. */
public final class TextSearchResult {
    public final Object[] row;
    public final double[] scores;

    public TextSearchResult(Object[] row, double[] scores) {
        this.row = row;
        this.scores = scores;
    }
}
