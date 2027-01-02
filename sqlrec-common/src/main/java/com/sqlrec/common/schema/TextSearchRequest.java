package com.sqlrec.common.schema;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rex.RexNode;

import java.util.List;
import java.util.Objects;

/** Describes one text lookup for one row from the left input. */
public final class TextSearchRequest {
    private final BoundFilter filter;
    private final List<RexNode> projects;
    private final List<RelFieldCollation> orderBy;
    private final int topK;

    public TextSearchRequest(
            BoundFilter filter,
            List<RexNode> projects,
            List<RelFieldCollation> orderBy,
            int topK) {
        this.filter = Objects.requireNonNull(filter, "filter");
        this.projects = List.copyOf(projects);
        this.orderBy = List.copyOf(orderBy);
        if (orderBy.isEmpty()) {
            throw new IllegalArgumentException("Text lookup requires ORDER BY");
        }
        if (topK <= 0) {
            throw new IllegalArgumentException("topK must be greater than zero");
        }
        this.topK = topK;
    }

    public BoundFilter getFilter() {
        return filter;
    }

    /** Extra expressions computed by the connector, in TextSearchResult.values order. */
    public List<RexNode> getProjects() {
        return projects;
    }

    /** Both WHERE and ORDER BY index document columns followed by getProjects(). */
    public List<RelFieldCollation> getOrderBy() {
        return orderBy;
    }

    public int getTopK() {
        return topK;
    }
}
