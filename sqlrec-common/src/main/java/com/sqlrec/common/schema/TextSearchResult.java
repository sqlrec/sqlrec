package com.sqlrec.common.schema;

/** One document and the computed values in {@link TextSearchRequest#getProjects()} order. */
public final class TextSearchResult {
    public final Object[] row;
    public final Object[] values;

    public TextSearchResult(Object[] row, Object[] values) {
        this.row = row;
        this.values = values;
    }
}
