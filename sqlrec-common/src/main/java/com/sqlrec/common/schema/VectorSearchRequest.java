package com.sqlrec.common.schema;

import java.util.List;
import java.util.Objects;

/** Describes one vector lookup for one row from the left input. */
public final class VectorSearchRequest {
    public enum VectorSearchMetric {
        INDEX_DEFAULT,
        IP,
        COSINE,
        L2
    }

    private final List<Float> embedding;
    private final String vectorField;
    private final BoundFilter filter;
    private final int topK;
    private final VectorSearchMetric metric;

    public VectorSearchRequest(
            List<Float> embedding,
            String vectorField,
            BoundFilter filter,
            int topK) {
        this(embedding, vectorField, filter, topK, VectorSearchMetric.INDEX_DEFAULT);
    }

    public VectorSearchRequest(
            List<Float> embedding,
            String vectorField,
            BoundFilter filter,
            int topK,
            VectorSearchMetric metric) {
        this.embedding = Objects.requireNonNull(embedding, "embedding");
        this.vectorField = Objects.requireNonNull(vectorField, "vectorField");
        this.filter = Objects.requireNonNull(filter, "filter");
        if (topK <= 0) {
            throw new IllegalArgumentException("topK must be greater than zero");
        }
        this.topK = topK;
        this.metric = Objects.requireNonNull(metric, "metric");
    }

    public List<Float> getEmbedding() {
        return embedding;
    }

    public String getVectorField() {
        return vectorField;
    }

    public BoundFilter getFilter() {
        return filter;
    }

    public int getTopK() {
        return topK;
    }

    public VectorSearchMetric getMetric() {
        return metric;
    }
}
