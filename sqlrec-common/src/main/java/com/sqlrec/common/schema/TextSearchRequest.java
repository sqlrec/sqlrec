package com.sqlrec.common.schema;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;

import java.util.List;
import java.util.Objects;

/** Describes one text lookup for one row from the left input. */
public final class TextSearchRequest {
    private final Object[] leftRow;
    private final RexNode filterCondition;
    private final List<RexCall> scores;
    private final List<RelFieldCollation> orderBy;
    private final Double minScore;
    private final int topK;

    public TextSearchRequest(
            Object[] leftRow,
            RexNode filterCondition,
            List<RexCall> scores,
            List<RelFieldCollation> orderBy,
            Double minScore,
            int topK) {
        this.leftRow = Objects.requireNonNull(leftRow, "leftRow");
        this.filterCondition = Objects.requireNonNull(filterCondition, "filterCondition");
        this.scores = List.copyOf(scores);
        this.orderBy = List.copyOf(orderBy);
        this.minScore = minScore;
        if (orderBy.isEmpty()) {
            throw new IllegalArgumentException("Text lookup requires ORDER BY");
        }
        if (topK <= 0) {
            throw new IllegalArgumentException("topK must be greater than zero");
        }
        this.topK = topK;
    }

    public Object[] getLeftRow() {
        return leftRow;
    }

    /** Input references use the original join layout (left columns followed by right). */
    public RexNode getFilterCondition() {
        return filterCondition;
    }

    /** Matching calls in result order. The first score is used for ranking and minScore. */
    public List<RexCall> getScores() {
        return scores;
    }

    /** Indices are relative to the right row, followed by the first score. */
    public List<RelFieldCollation> getOrderBy() {
        return orderBy;
    }

    public Double getMinScore() {
        return minScore;
    }

    public int getTopK() {
        return topK;
    }
}
