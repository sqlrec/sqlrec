package com.sqlrec.common.schema;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.Table;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;

import java.util.List;

public interface TextSearchable extends Table {
    String getTableName();

    /** Reject unsupported filters, computed columns and ordering before binding any input row. */
    void validateTextSearch(RexNode condition, List<RexNode> projects,
                            List<RelFieldCollation> orderBy);

    List<TextSearchResult> searchByTextImpl(TextSearchRequest request);

    default List<TextSearchResult> searchByText(TextSearchRequest request) {
        long start = System.nanoTime();
        int count = 0;
        String status = "success";
        try {
            List<TextSearchResult> hits = searchByTextImpl(request);
            var fields = getRowType(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT)).getFieldList();
            for (TextSearchResult hit : hits) {
                if (hit.values.length != request.getProjects().size()) {
                    throw new IllegalArgumentException("Unexpected number of projected values from " + getTableName());
                }
                RowTransformUtils.convertRowType(hit.row, fields);
            }
            count = hits.size();
            return hits;
        } catch (Throwable e) {
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            MetricsUtils.recordTableQuery(getTableName(), status, Consts.METRICS_TABLE_TEXT_SEARCH_DURATION,
                    Consts.METRICS_TABLE_TEXT_SEARCH_ROWS, System.nanoTime() - start, count);
        }
    }
}
